package camera_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/camera"
	"github.com/zerolink-m/zerohome-go/internal/cluster/recording"
	"github.com/zerolink-m/zerohome-go/internal/cluster/runtime"
	"github.com/zerolink-m/zerohome-go/internal/cluster/webrtc"
	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/recorder"
	"github.com/zerolink-m/zerohome-go/internal/media/relay"
	"github.com/zerolink-m/zerohome-go/internal/store"
	"github.com/zerolink-m/zerohome-go/internal/testmysql"
)

type repository struct {
	mu                 sync.Mutex
	advance            bool
	acquired, released int
	lose               bool
}

func (r *repository) TryAcquireClusterLease(_ context.Context, fn string, id int64, node, holder string, ttl int64) (*store.ClusterLease, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	generation := int64(42)
	if r.advance {
		generation += int64(r.acquired)
	}
	r.acquired++
	return &store.ClusterLease{Function: fn, ResourceID: id, OwnerNodeID: node, Holder: holder, Generation: generation, ExpiresAt: time.Now().Unix() + ttl}, nil
}
func (r *repository) RenewClusterLease(_ context.Context, l store.ClusterLease, ttl int64, _ *bool) (*store.ClusterLease, error) {
	if r.lose {
		return nil, nil
	}
	l.ExpiresAt = time.Now().Unix() + ttl
	return &l, nil
}
func (r *repository) ReleaseClusterLease(context.Context, store.ClusterLease) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.released++
	return true, nil
}

func runner(t *testing.T, repo *repository) *worker.Runner {
	t.Helper()
	r, err := worker.New(repo, worker.Config{NodeID: "node", TTL: 4 * time.Second, RenewInterval: time.Second, StopTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

var key = worker.Key{Function: "ingest", ResourceID: 7}

type input func(context.Context) error

func (f input) RunAV(ctx context.Context, _ webrtc.Encode) error { return f(ctx) }

func TestRejectMismatchesBeforeEitherAdapterStarts(t *testing.T) {
	h, other := ingest.New(0, 0), ingest.New(0, 0)
	gen := h.Reset(nil)
	other.Reset(nil)
	primary, err := camera.New("node", 7, h, gen, "secret", func(context.Context, uint32) (net.Conn, error) {
		t.Error("unexpected relay accept")
		return nil, errors.New("unexpected accept")
	}, func(relay.Producer) (webrtc.Input, error) {
		t.Error("unexpected WebRTC bind")
		return nil, errors.New("unexpected bind")
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	checked := errors.New("checked")
	factory := func(_ context.Context, l store.ClusterLease) (func(context.Context) error, error) {
		return func(work context.Context) error {
			bad := l
			bad.ExpiresAt++
			if primary(ctx, l, h) != worker.ErrFenced || primary(work, bad, h) != worker.ErrFenced {
				t.Error("accepted unconfirmed lease")
			}
			if primary(work, l, other) != store.ErrInvalidClusterLease {
				t.Error("accepted wrong hub with matching generation")
			}
			h.Reset(nil)
			if primary(work, l, h) != ingest.ErrStaleProducer {
				t.Error("accepted replacement generation")
			}
			return checked
		}, nil
	}
	if err := runner(t, &repository{}).Run(ctx, key, runtime.TaskHooks(factory, cancel)); !errors.Is(err, checked) {
		t.Fatal(err)
	}
}

func TestFactoryReacquisition(t *testing.T) {
	for _, mode := range []string{"fresh", "same hub generation", "same lease generation", "reset before task"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			if err := os.Mkdir(filepath.Join(root, "7"), 0700); err != nil {
				t.Fatal(err)
			}
			synctest.Test(t, func(t *testing.T) {
				repo := &repository{advance: mode != "same lease generation"}
				r := runner(t, repo)
				type probe struct {
					hub            *ingest.Hub
					accepts, binds int
					producer       relay.Producer
				}
				probes := map[int64]*probe{7: {hub: ingest.New(0, 0)}, 8: {hub: ingest.New(0, 0)}}
				configs := make(map[int64]camera.Config)
				for id, p := range probes {
					configs[id] = camera.Config{Hub: p.hub, Record: id == 7, Secret: "secret",
						Accept: func(ctx context.Context, got uint32) (net.Conn, error) {
							if int64(got) != id {
								t.Errorf("camera %d accepted %d", id, got)
							}
							p.accepts++
							<-ctx.Done()
							return nil, ctx.Err()
						},
						Bind: func(got relay.Producer) (webrtc.Input, error) {
							p.binds++
							p.producer = got
							return input(func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }), nil
						},
					}
				}
				limits := recorder.Rotation{TargetDuration: time.Second, MaxBytes: 4096, MaxClips: 1}
				factory, err := camera.NewFactory("node", root, configs, limits, time.Second)
				if err != nil {
					t.Fatal(err)
				}
				configs[8] = configs[7]
				if _, err := camera.NewFactory("node", root, configs, limits, time.Second); !errors.Is(err, recorder.ErrBinding) {
					t.Fatal("duplicate hub", err)
				}
				for round := 1; round <= 2; round++ {
					ctx, cancel := context.WithCancelCause(t.Context())
					defer cancel(nil)
					done := make(chan error, 2)
					for id, p := range probes {
						if round == 1 || mode != "same hub generation" {
							p.hub.Reset(nil)
						}
						f := factory
						if round == 2 && mode == "reset before task" {
							f = func(ctx context.Context, l store.ClusterLease) (func(context.Context) error, error) {
								task, err := factory(ctx, l)
								p.hub.Reset(nil)
								return task, err
							}
						}
						// Exercise each rejection in isolation so sibling cancellation
						// cannot mask a missing fence on the unrecorded camera.
						if round == 2 && mode != "fresh" {
							if (mode == "same lease generation") != (id == 7) {
								continue
							}
						}
						go func() {
							done <- r.Run(ctx, worker.Key{Function: "ingest", ResourceID: id}, runtime.TaskHooks(f, cancel))
						}()
					}
					synctest.Wait()
					if round == 2 && mode != "fresh" {
						want := ingest.ErrStaleProducer
						if mode == "same lease generation" {
							want = recorder.ErrBinding
						}
						if !errors.Is(context.Cause(ctx), want) {
							t.Fatalf("cause %v, want %v", context.Cause(ctx), want)
						}
						for _, p := range probes {
							if p.accepts != 1 || p.binds != 1 || p.hub.Viewers() != 0 {
								t.Fatal("fenced acquisition started work")
							}
						}
						return
					}
					for id, p := range probes {
						got := p.producer
						if p.accepts != round || p.binds != round || got.Hub != p.hub || got.Generation != p.hub.Generation().ID || got.Lease.ResourceID != id || got.LeaseContext.Err() != nil {
							t.Fatalf("camera %d round %d: unexpected binding, cause %v", id, round, context.Cause(ctx))
						}
					}
					if probes[7].hub.Viewers() != 1 || probes[8].hub.Viewers() != 0 {
						t.Fatal("wrong recorder subscription")
					}
					cancel(nil)
					for range probes {
						if err := <-done; !errors.Is(err, context.Canceled) {
							t.Fatal(err)
						}
					}
					if repo.released != round*2 || probes[7].hub.Viewers() != 0 {
						t.Fatal("incomplete drain")
					}
				}
			})
		})
	}
}

func TestCameraLifecycle(t *testing.T) {
	for _, mode := range []string{"record and drain", "lease loss", "reset", "relay failure", "input failure"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			if err := os.Mkdir(filepath.Join(root, "7"), 0700); err != nil {
				t.Fatal(err)
			}
			synctest.Test(t, func(t *testing.T) {
				h := ingest.New(0, 0)
				gen := h.Reset(nil)
				repo := &repository{lose: mode == "lease loss"}
				r := runner(t, repo)
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(nil)
				incoming := make(chan net.Conn)
				acceptErr, inputErr := errors.New("accept failed"), errors.New("input failed")
				failInput, cleanup := make(chan struct{}), make(chan struct{})
				var producer relay.Producer
				var live *ingest.Subscription
				var accepting, joined bool
				accept := func(ctx context.Context, id uint32) (net.Conn, error) {
					l, ok := worker.CurrentLease(ctx)
					if !ok || id != 7 || l.Generation != 42 || h.Generation().ID != gen {
						t.Error("unexpected relay binding")
					}
					accepting = true
					defer func() { accepting = false }()
					select {
					case c := <-incoming:
						if c == nil {
							return nil, acceptErr
						}
						return c, nil
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				bind := func(p relay.Producer) (webrtc.Input, error) {
					l, ok := worker.CurrentLease(p.LeaseContext)
					if !ok || l != p.Lease || l.Generation != 42 || p.Hub != h || p.Generation != gen || producer.Hub != nil {
						t.Error("unexpected WebRTC binding")
					}
					producer = p
					return input(func(ctx context.Context) error {
						s, ok := p.Hub.SubscribeLiveGeneration(p.Generation)
						if !ok {
							return ingest.ErrStaleProducer
						}
						live = s
						defer s.Close()
						defer func() { joined = true }()
						select {
						case <-failInput:
							return inputErr
						case <-ctx.Done():
							<-cleanup
							if mode == "relay failure" {
								return errors.Join(ctx.Err(), inputErr)
							}
							return ctx.Err()
						}
					}), nil
				}
				primary, err := camera.New("node", 7, h, gen, "secret", accept, bind)
				if err != nil {
					t.Fatal(err)
				}
				record := mode == "record and drain"
				limits := recorder.Rotation{TargetDuration: time.Second, MaxBytes: 4096, MaxClips: 1}
				factory, err := recording.WithRecording(primary, "node", root, map[int64]*ingest.Hub{7: h}, map[int64]bool{7: record}, limits, time.Second)
				if err != nil {
					t.Fatal(err)
				}
				done := make(chan error, 1)
				go func() { done <- r.Run(ctx, key, runtime.TaskHooks(factory, cancel)) }()
				synctest.Wait()
				if !accepting || producer.Hub == nil {
					t.Fatal("consumers did not start")
				}
				if err := r.Run(ctx, key, runtime.TaskHooks(factory, cancel)); err != worker.ErrBusy || repo.acquired != 1 {
					t.Fatalf("duplicate run: %v, acquisitions %d", err, repo.acquired)
				}
				if err := primary(producer.LeaseContext, producer.Lease, h); err != worker.ErrBusy {
					t.Fatalf("duplicate consumer: %v", err)
				}
				peer, server := net.Pipe()
				defer peer.Close()
				incoming <- server
				if _, err := relay.ClientHandshake(peer, "client", "secret"); err != nil {
					t.Fatal(err)
				}
				msg, err := relay.EncodeFrame(relay.TypeSubscribe, 1, relay.EncodeSubscribe(7))
				if err != nil {
					t.Fatal(err)
				}
				if _, err := peer.Write(msg); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				wantViewers := 2
				if record {
					wantViewers++
				}
				if h.Viewers() != wantViewers {
					t.Fatalf("viewers %d, want %d", h.Viewers(), wantViewers)
				}
				if !record {
					const initSegment = "\x00\x00\x00\x08ftyp\x00\x00\x00\x08moov"
					if err := h.FeedRemote(gen, []byte(initSegment), nil); err != nil {
						t.Fatal(err)
					}
					if f, err := relay.ReadFrame(peer); err != nil || f.Type != relay.TypeState {
						t.Fatalf("relay state: %v, %v", f, err)
					}
					f, err := relay.ReadFrame(peer)
					if err != nil || f.Type != relay.TypeInit || string(f.Payload) != initSegment {
						t.Fatalf("relay init: %v, %v", f, err)
					}
					if b, err := live.Next(ctx); err != nil || string(b) != initSegment {
						t.Fatalf("WebRTC init: %v, %v", b, err)
					}
				}
				want := context.Canceled
				switch mode {
				case "record and drain":
					time.Sleep(5 * time.Second) // virtual time, past the original grant
					if l, ok := worker.CurrentLease(producer.LeaseContext); !ok || l.ExpiresAt <= producer.Lease.ExpiresAt {
						t.Fatal("grant not renewed")
					}
					cancel(nil)
				case "lease loss":
					time.Sleep(time.Second)
					want = worker.ErrLeaseLost
				case "reset":
					h.Reset(nil)
					want = ingest.ErrStaleProducer
				case "relay failure":
					incoming <- nil
					want = acceptErr
				case "input failure":
					close(failInput)
					want = inputErr
				}
				synctest.Wait()
				if accepting || producer.LeaseContext.Err() == nil {
					t.Fatal("sibling still active")
				}
				if mode != "input failure" && (len(done) != 0 || repo.released != 0) {
					t.Fatal("worker stopped before input joined")
				}
				close(cleanup)
				err = <-done
				if !errors.Is(err, want) || (mode == "relay failure" && !errors.Is(err, inputErr)) {
					t.Fatalf("worker: %v, want %v", err, want)
				}
				if !joined || h.Viewers() != 0 || repo.acquired != 1 || (repo.released == 1) != record {
					t.Fatalf("joined %v, viewers %d, repo %+v", joined, h.Viewers(), repo)
				}
				if _, err := peer.Read(make([]byte, 1)); err == nil {
					t.Fatal("peer still open")
				}
			})
		})
	}
}

func TestOwnedSource(t *testing.T) {
	for _, mode := range []string{"reacquire", "duplicate lease", "admission", "loss", "source", "relay", "input", "recording", "replacement", "timeout", "input timeout"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			if err := os.Mkdir(filepath.Join(root, "7"), 0700); err != nil {
				t.Fatal(err)
			}
			synctest.Test(t, func(t *testing.T) {
				h := ingest.New(0, 0)
				repo := &repository{advance: mode != "duplicate lease", lose: mode == "loss"}
				r := runner(t, repo)
				failure := errors.New("synthetic failure")
				fail := make(chan struct{})
				unblock := make(chan struct{})
				var starts, stops int
				var generation uint64
				var bound relay.Producer
				var accepting, encoding atomic.Bool
				timeout := mode == "timeout" || mode == "input timeout"
				record := mode != "duplicate lease" && mode != "replacement"
				cfg := camera.Config{Hub: h, Secret: "secret", Record: record,
					Source: func(ctx context.Context, got *ingest.Hub, gen uint64) error {
						grant, ok := worker.CurrentLease(ctx)
						if !ok || grant.ResourceID != 7 || got != h || gen != h.Generation().ID || gen <= generation || record && h.Viewers() == 0 {
							t.Error("source started without pinned grant, hub or recorder")
						}
						starts++
						generation = gen
						defer func() { stops++ }()
						if !record {
							if err := got.FeedRemote(gen, []byte("init"), []byte("fragment")); err != nil {
								return err
							}
						}
						select {
						case <-fail:
							if mode == "source" {
								return failure
							}
							if mode == "recording" {
								if err := got.FeedRemote(gen, []byte("invalid init"), nil); err != nil {
									return err
								}
							}
						case <-ctx.Done():
						}
						<-ctx.Done()
						if got.FeedRemote(gen, []byte("cleanup"), nil) != ingest.ErrStaleProducer {
							t.Error("source could publish during cleanup")
						}
						if mode == "loss" || mode == "timeout" {
							<-unblock
						}
						return ctx.Err()
					},
					Accept: func(ctx context.Context, id uint32) (net.Conn, error) {
						accepting.Store(true)
						defer accepting.Store(false)
						if mode == "relay" {
							select {
							case <-fail:
								return nil, failure
							case <-ctx.Done():
							}
						}
						<-ctx.Done()
						return nil, ctx.Err()
					},
					Bind: func(p relay.Producer) (webrtc.Input, error) {
						bound = p
						return input(func(ctx context.Context) error {
							encoding.Store(true)
							defer encoding.Store(false)
							if mode == "input timeout" {
								<-ctx.Done()
								<-unblock
								return ctx.Err()
							}
							if !record {
								sub, ok := p.Hub.SubscribeGeneration(p.Generation)
								if !ok {
									return ingest.ErrStaleProducer
								}
								defer sub.Close()
								for _, want := range []string{"init", "fragment"} {
									data, err := sub.Next(ctx)
									if err != nil || string(data) != want {
										t.Error("missing source data", err)
										return failure
									}
								}
							}
							if mode == "input" {
								select {
								case <-fail:
									return failure
								case <-ctx.Done():
								}
							}
							<-ctx.Done()
							return ctx.Err()
						}), nil
					},
				}
				limits := recorder.Rotation{TargetDuration: time.Second, MaxBytes: 4096, MaxClips: 1}
				if mode == "admission" {
					limits.MaxBytes = 0
				}
				factory, err := camera.NewFactory("node", root, map[int64]camera.Config{7: cfg}, limits, time.Second)
				if err != nil {
					t.Fatal(err)
				}
				for round := 1; round <= 2; round++ {
					before := h.Generation().ID
					ctx, cancel := context.WithCancelCause(t.Context())
					defer cancel(nil)
					done := make(chan error, 1)
					go func() { done <- r.Run(ctx, key, runtime.TaskHooks(factory, cancel)) }()
					synctest.Wait()
					if mode == "admission" || round == 2 && mode == "duplicate lease" {
						want := recorder.ErrInput
						if round == 2 {
							want = recorder.ErrBinding
							if h.Generation().ID != before {
								t.Fatal("duplicate reset")
							}
						}
						if err := <-done; !errors.Is(err, want) || starts != round-1 || accepting.Load() || encoding.Load() || h.Viewers() != 0 {
							t.Fatal("unexpected admission", err)
						}
						return
					}
					if starts != round || !accepting.Load() || !encoding.Load() || bound.Hub != h || bound.Generation != generation || generation != before+1 {
						t.Fatal("incoherent acquisition", context.Cause(ctx))
					}
					duplicate, err := factory(bound.LeaseContext, bound.Lease)
					if err != nil {
						t.Fatal(err)
					}
					if err := duplicate(bound.LeaseContext); !errors.Is(err, recorder.ErrBusy) || h.Generation().ID != generation {
						t.Fatal("duplicate task", err)
					}
					want := failure
					switch mode {
					case "loss":
						time.Sleep(time.Second)
						want = worker.ErrLeaseLost
					case "replacement":
						h.Reset(nil)
						want = ingest.ErrStaleProducer
					case "recording":
						close(fail)
						want = recorder.ErrInput
					case "reacquire", "duplicate lease", "timeout", "input timeout":
						cancel(nil)
						want = context.Canceled
					default:
						close(fail)
					}
					synctest.Wait()
					if h.FeedRemote(generation, []byte("late"), nil) != ingest.ErrStaleProducer || h.Viewers() != 0 || accepting.Load() || encoding.Load() != (mode == "input timeout") || bound.LeaseContext.Err() == nil {
						t.Fatal("uncanceled work or stale publisher")
					}
					if mode == "replacement" && h.Generation().ID != generation+1 {
						t.Fatal("replacement reset")
					}
					if mode == "loss" || timeout {
						if len(done) != 0 || repo.released != 0 {
							t.Fatal("did not await cleanup")
						}
						if timeout {
							time.Sleep(time.Second)
							synctest.Wait()
							if len(done) == 0 {
								t.Fatal("task stop unbounded")
							}
							want = context.DeadlineExceeded
						}
						close(unblock)
						synctest.Wait()
					}
					err = <-done
					if !errors.Is(err, want) || stops != round || repo.acquired != round {
						t.Fatalf("round %d: %v, want %v; stops %d", round, err, want, stops)
					}
					if mode != "reacquire" && mode != "duplicate lease" {
						if repo.released != 0 {
							t.Fatal("released failed task")
						}
						return
					}
					if repo.released != round {
						t.Fatal("missing release")
					}
				}
			})
		})
	}
}

func TestRecordingOnlyValidation(t *testing.T) {
	h := ingest.New(0, 0)
	source := func(context.Context, *ingest.Hub, uint64) error { t.Error("unexpected start"); return nil }
	accept := func(context.Context, uint32) (net.Conn, error) { return nil, nil }
	bind := func(relay.Producer) (webrtc.Input, error) { return nil, nil }
	valid := camera.Config{Hub: h, Record: true, Source: source}
	root := t.TempDir()
	limits := recorder.Rotation{TargetDuration: time.Second, MaxBytes: 4096, MaxClips: 1}
	for name, configs := range map[string]map[int64]camera.Config{
		"empty":          nil,
		"no outputs":     {7: {Hub: h, Source: source}},
		"no source":      {7: {Hub: h, Record: true}},
		"no hub":         {7: {Record: true, Source: source}},
		"shared hub":     {7: valid, 8: valid},
		"invalid id":     {0: valid},
		"overflow":       {1 << 32: valid},
		"unused secret":  {7: {Hub: h, Record: true, Source: source, Secret: "secret"}},
		"missing secret": {7: {Hub: h, Record: true, Source: source, Accept: accept, Bind: bind, Secret: " "}},
		"missing accept": {7: {Hub: h, Record: true, Source: source, Secret: "secret", Bind: bind}},
		"missing bind":   {7: {Hub: h, Record: true, Source: source, Secret: "secret", Accept: accept}},
		"bind alone":     {7: {Hub: h, Record: true, Source: source, Bind: bind}},
		"accept alone":   {7: {Hub: h, Record: true, Source: source, Accept: accept}},
	} {
		if _, err := camera.NewFactory("node", root, configs, limits, time.Second); !errors.Is(err, recorder.ErrBinding) {
			t.Errorf("%s: %v", name, err)
		}
	}
	factory, err := camera.NewFactory("node", root, map[int64]camera.Config{7: valid}, limits, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	before := h.Generation()
	task, err := factory(t.Context(), store.ClusterLease{Function: "ingest", ResourceID: 7, OwnerNodeID: "node", Holder: "fake", Generation: 1, ExpiresAt: time.Now().Unix() + 60})
	if err != nil {
		t.Fatal(err)
	}
	if err := task(t.Context()); !errors.Is(err, worker.ErrFenced) || h.Generation() != before {
		t.Fatal("untrusted acquisition", err)
	}
}

func TestRecordingOnlyTaskHooks(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "7"), 0700); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		h := ingest.New(0, 0)
		repo := &repository{advance: true}
		r := runner(t, repo)
		var starts, stops int
		var unblock chan struct{}
		var factory runtime.Factory
		cfg := camera.Config{Hub: h, Record: true, Source: func(ctx context.Context, got *ingest.Hub, gen uint64) error {
			starts++
			lease, ok := worker.CurrentLease(ctx)
			if !ok || got != h || gen != h.Generation().ID || h.Viewers() != 1 {
				t.Error("source not pinned to subscribed generation")
			}
			duplicate, err := factory(ctx, lease)
			if err != nil || !errors.Is(duplicate(ctx), recorder.ErrBusy) {
				t.Error("duplicate task not fenced", err)
			}
			<-ctx.Done()
			if got.FeedRemote(gen, []byte("late"), nil) != ingest.ErrStaleProducer {
				t.Error("generation not revoked")
			}
			<-unblock
			stops++
			return ctx.Err()
		}}
		var err error
		factory, err = camera.NewFactory("node", root, map[int64]camera.Config{7: cfg}, recorder.Rotation{TargetDuration: time.Second, MaxBytes: 4096, MaxClips: 1}, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		for round := 1; round <= 3; round++ {
			before := h.Generation().ID
			unblock = make(chan struct{})
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			done := make(chan error, 1)
			go func() { done <- r.Run(ctx, key, runtime.TaskHooks(factory, cancel)) }()
			synctest.Wait()
			if starts != round || h.Generation().ID != before+1 || h.Viewers() != 1 {
				t.Fatal("unexpected start", context.Cause(ctx))
			}
			want := context.Canceled
			if round == 3 {
				// A failed recorder must stop the source and prevent release.
				if err := h.FeedRemote(h.Generation().ID, []byte("invalid init"), nil); err != nil {
					t.Fatal(err)
				}
				want = recorder.ErrInput
			} else {
				cancel(nil)
			}
			synctest.Wait()
			if h.Viewers() != 0 || repo.released != round-1 || len(done) != 0 {
				t.Fatal("incomplete drain or premature release")
			}
			close(unblock)
			if err := <-done; !errors.Is(err, want) || repo.released != min(round, 2) || stops != round {
				t.Fatal("failed drain", err)
			}
		}
	})
}

// Two GOPs without a trailer rotate one complete clip and leave another pending.
func syntheticGOPs(ctx context.Context) ([]byte, error) {
	return exec.CommandContext(ctx, "ffmpeg", "-nostdin", "-v", "error", "-f", "lavfi", "-i", "testsrc2=size=128x72:rate=10", "-t", "2", "-c:v", "libx264", "-threads:v", "1", "-g", "10", "-movflags", "frag_keyframe+empty_moov+default_base_moof+skip_trailer", "-f", "mp4", "pipe:1").Output()
}

func TestRecordingOnlyFFmpeg(t *testing.T) {
	if os.Getenv("ZEROHOME_TEST_FFMPEG") != "1" {
		t.Skip("set ZEROHOME_TEST_FFMPEG=1")
	}
	root := t.TempDir()
	dir := filepath.Join(root, "7")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(t.Context(), 15*time.Second)
	defer stop()
	h := ingest.New(0, 0)
	cfg := camera.Config{Hub: h, Record: true, Source: func(ctx context.Context, h *ingest.Hub, gen uint64) error {
		media, err := syntheticGOPs(ctx)
		if err != nil {
			return err
		}
		if err := h.Feed(gen, media); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	}}
	factory, err := camera.NewFactory("node", root, map[int64]camera.Config{7: cfg}, recorder.Rotation{TargetDuration: time.Second, MaxBytes: recorder.MaxInputBytes, MaxClips: 2}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	repo := &repository{}
	r := runner(t, repo)
	work, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	done := make(chan error, 1)
	go func() { done <- r.Run(work, key, runtime.TaskHooks(factory, cancel)) }()
	for {
		select {
		case err := <-done:
			t.Fatalf("early exit: %v (%v)", err, context.Cause(work))
		case <-time.After(20 * time.Millisecond):
			paths, err := filepath.Glob(filepath.Join(dir, "*.mp4"))
			if err != nil {
				t.Fatal(err)
			}
			if len(paths) == 0 {
				continue
			}
			cancel(nil)
			if err := <-done; !errors.Is(err, context.Canceled) || repo.released != 1 || h.Viewers() != 0 {
				t.Fatal("drain", err)
			}
			if err := exec.CommandContext(ctx, "ffprobe", "-v", "error", "-protocol_whitelist", "file", "-f", "mov", "-show_streams", paths[0]).Run(); err != nil {
				t.Fatal(err)
			}
			return
		}
	}
}

// Requires ZEROHOME_TEST_FFMPEG=1 and ZEROHOME_STORE_TEST_MYSQLD=/absolute/path/to/mysqld.
func TestRunNodeRecordingOnlyMySQL(t *testing.T) {
	if os.Getenv("ZEROHOME_TEST_FFMPEG") != "1" {
		t.Skip("set ZEROHOME_TEST_FFMPEG=1")
	}
	db, node := recordingNode(t)
	var generation int64
	for _, tc := range []struct {
		name string
		want error
	}{{"cancel", context.Canceled}, {"lease_loss", worker.ErrLeaseLost}} {
		t.Run(tc.name, func(t *testing.T) {
			generation++
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			root := t.TempDir()
			dir := filepath.Join(root, "7")
			if err := os.Mkdir(dir, 0700); err != nil {
				t.Fatal(err)
			}
			h := ingest.New(0, 0)
			started := make(chan store.ClusterLease, 1)
			lateFeed := make(chan error, 1)
			cfg := camera.Config{Hub: h, Record: true, Source: func(work context.Context, hub *ingest.Hub, gen uint64) error {
				lease, ok := worker.CurrentLease(work)
				if !ok || hub != h || h.Viewers() != 1 {
					return errors.New("missing live lease or recorder subscription")
				}
				started <- lease
				media, err := syntheticGOPs(work)
				if err != nil {
					return err
				}
				if err := hub.Feed(gen, media); err != nil {
					return err
				}
				<-work.Done()
				// Only probe once the local worker has detected the loss, not
				// in the interval between the SQL update and the next renewal.
				lateFeed <- hub.Feed(gen, media)
				return work.Err()
			}}
			limits := recorder.Rotation{TargetDuration: time.Second, MaxBytes: recorder.MaxInputBytes, MaxClips: 2}
			factory, err := camera.NewFactory(node.NodeID, root, map[int64]camera.Config{7: cfg}, limits, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan struct{})
			var result error
			go func() {
				defer close(done)
				result = runtime.RunNode(ctx, db, node, map[string]runtime.Factory{"ingest": factory})
			}()
			defer func() {
				cancel()
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Error("node did not exit")
				}
			}()
			var lease store.ClusterLease
			select {
			case lease = <-started:
			case <-done:
				t.Fatalf("early node exit: %v", result)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			const key = " WHERE `function`='ingest' AND resource_id=7"
			var live bool
			err = db.QueryRowContext(ctx, "SELECT owner_node_id=? AND holder=? AND generation=? AND expires_at>UNIX_TIMESTAMP() FROM assignments"+key, node.NodeID, lease.Holder, generation).Scan(&live)
			if err != nil || !live || lease.Function != "ingest" || lease.ResourceID != 7 || lease.OwnerNodeID != node.NodeID || lease.Holder == "" || lease.Generation != generation {
				t.Fatalf("unexpected acquisition: %+v live=%v err=%v", lease, live, err)
			}
			var clip string
			for clip == "" {
				select {
				case <-done:
					t.Fatalf("exit before publication: %v", result)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(20 * time.Millisecond):
					paths, err := filepath.Glob(filepath.Join(dir, "*.mp4"))
					if err != nil {
						t.Fatal(err)
					}
					if len(paths) > 0 {
						clip = paths[0]
					}
				}
			}
			before, err := os.ReadFile(clip)
			if err != nil {
				t.Fatal(err)
			}
			frames, err := exec.CommandContext(ctx, "ffmpeg", "-nostdin", "-v", "error", "-xerror", "-protocol_whitelist", "file", "-f", "mov", "-i", clip, "-map", "0:v:0", "-threads:v", "1", "-pix_fmt", "gray", "-f", "rawvideo", "pipe:1").Output()
			if err != nil || len(frames) != 128*72*10 {
				t.Fatalf("decode: %d bytes, %v", len(frames), err)
			}
			condition := "owner_node_id IS NULL AND holder IS NULL AND expires_at=0 AND generation=?"
			if tc.want == context.Canceled {
				cancel()
			} else {
				if _, err := db.ExecContext(ctx, "UPDATE assignments SET owner_node_id='peer',holder='replacement',generation=generation+1"+key); err != nil {
					t.Fatal(err)
				}
				condition = "owner_node_id='peer' AND holder='replacement' AND generation=?+1"
			}
			select {
			case <-done:
			case <-time.After(6 * time.Second):
				t.Fatal("node did not join recorder")
			}
			if !errors.Is(result, tc.want) || h.Viewers() != 0 {
				t.Fatalf("unexpected shutdown: %v viewers=%d", result, h.Viewers())
			}
			select {
			case err := <-lateFeed:
				if !errors.Is(err, ingest.ErrStaleProducer) {
					t.Fatalf("late publish was not fenced: %v", err)
				}
			default:
				t.Fatal("node exited without joining source cleanup")
			}
			var intact bool
			if err := db.QueryRowContext(t.Context(), "SELECT "+condition+" FROM assignments"+key, generation).Scan(&intact); err != nil || !intact {
				t.Fatalf("wrong assignment after stop: %v", err)
			}
			paths, err := filepath.Glob(filepath.Join(dir, "*.mp4"))
			if err != nil || len(paths) != 1 || paths[0] != clip {
				t.Fatalf("unexpected publication: %v %v", paths, err)
			}
			if after, err := os.ReadFile(clip); err != nil || !bytes.Equal(before, after) {
				t.Fatalf("completed clip changed: %v", err)
			}
		})
	}
}

func recordingNode(t *testing.T) (*sql.DB, runtime.NodeConfig) {
	t.Helper()
	server := testmysql.Start(t)
	if _, err := server.Admin.ExecContext(t.Context(), "CREATE DATABASE camera_test"); err != nil {
		t.Fatal(err)
	}
	db := server.Open(t, "camera_test")
	for _, stmt := range []string{
		`CREATE TABLE nodes (node_id VARCHAR(64) PRIMARY KEY, started_at BIGINT NOT NULL, heartbeat_at BIGINT NOT NULL, capabilities JSON, configuration JSON, version VARCHAR(64), address VARCHAR(255))`,
		"CREATE TABLE camera_assignment_locks (`function` VARCHAR(32) PRIMARY KEY, sequence BIGINT NOT NULL)",
		"INSERT INTO camera_assignment_locks VALUES ('ingest',0)",
		`CREATE TABLE node_capabilities (node_id VARCHAR(64), capability VARCHAR(64), capacity INT, PRIMARY KEY (node_id, capability))`,
		`CREATE TABLE cams (id INT PRIMARY KEY, enabled BOOLEAN, connection_resource_id INT, address VARCHAR(64))`,
		`INSERT INTO cams VALUES (7,1,NULL,'local')`,
		"CREATE TABLE assignments (id BIGINT PRIMARY KEY AUTO_INCREMENT, `function` VARCHAR(32) NOT NULL," + `
			resource_id INT NOT NULL, owner_node_id VARCHAR(64), generation BIGINT NOT NULL,
			expires_at BIGINT NOT NULL, updated_at BIGINT NOT NULL, holder VARCHAR(64),
			motion_active BOOLEAN NOT NULL DEFAULT FALSE, transfer_node_id VARCHAR(64), transfer_expires_at BIGINT,
			UNIQUE KEY (` + "`function`" + `, resource_id)) ENGINE=InnoDB`,
	} {
		if _, err := db.ExecContext(t.Context(), stmt); err != nil {
			t.Fatal(err)
		}
	}
	node := runtime.NodeConfig{IdentityPath: filepath.Join(t.TempDir(), "identity"), NodeID: "node",
		Advertisement:     store.ClusterNodeAdvertisement{Version: "test", Capabilities: map[string]bool{"ingest": true}},
		HeartbeatInterval: time.Second, WriteTimeout: time.Second, ReconcileInterval: 50 * time.Millisecond, SnapshotTimeout: time.Second,
		TTL: 12 * time.Second, RenewInterval: 3 * time.Second, StopTimeout: 3 * time.Second}
	return db, node
}

// The worker's acquisition token remains locally valid throughout these
// tests. Only the final SQL publication fence can reject the completed remux.
func TestRunNodeRecordingPublicationFence(t *testing.T) {
	if os.Getenv("ZEROHOME_TEST_FFMPEG") != "1" {
		t.Skip("set ZEROHOME_TEST_FFMPEG=1")
	}
	db, node := recordingNode(t)
	node.TTL, node.RenewInterval = 60*time.Second, 20*time.Second
	const key = " WHERE `function`='ingest' AND resource_id=7"
	for _, tc := range []struct{ name, change string }{
		{"replacement", "owner_node_id='peer', holder='replacement', generation=generation+1"},
		{"owner", "owner_node_id='NODE'"},
		{"holder", "holder='replacement'"},
		{"generation", "generation=generation+1"},
		{"expiry_after_lock_wait", "expires_at=UNIX_TIMESTAMP()+3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			node := node
			if tc.name == "expiry_after_lock_wait" {
				// Keep handoff scans out of the assignment lock wait.
				node.ReconcileInterval = 5 * time.Second
			}
			// Each case starts with a new assignment on this private server.
			if _, err := db.ExecContext(ctx, "DELETE FROM assignments"+key); err != nil {
				t.Fatal(err)
			}
			root := t.TempDir()
			dir := filepath.Join(root, "7")
			if err := os.Mkdir(dir, 0700); err != nil {
				t.Fatal(err)
			}
			ready, feed := make(chan struct{}), make(chan struct{})
			h := ingest.New(0, 0)
			cfg := camera.Config{Hub: h, Record: true, Source: func(work context.Context, hub *ingest.Hub, gen uint64) error {
				media, err := syntheticGOPs(work)
				if err != nil {
					return err
				}
				close(ready)
				select {
				case <-work.Done():
					return work.Err()
				case <-feed:
				}
				if _, ok := worker.CurrentLease(work); !ok {
					return worker.ErrFenced
				}
				if err := hub.Feed(gen, media); err != nil {
					return err
				}
				<-work.Done()
				return work.Err()
			}}
			limits := recorder.Rotation{TargetDuration: time.Second, MaxBytes: recorder.MaxInputBytes, MaxClips: 2}
			factory, err := camera.NewFactory(node.NodeID, root, map[int64]camera.Config{7: cfg}, limits, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan struct{})
			var result error
			go func() {
				defer close(done)
				result = runtime.RunNode(ctx, db, node, map[string]runtime.Factory{"ingest": factory})
			}()
			defer func() {
				cancel()
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Error("node did not exit")
				}
			}()
			select {
			case <-ready:
			case <-done:
				t.Fatalf("early node exit: %v", result)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if _, err := db.ExecContext(ctx, "UPDATE assignments SET "+tc.change+key); err != nil {
				t.Fatal(err)
			}
			if tc.name == "expiry_after_lock_wait" {
				blocker, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer blocker.Rollback()
				var id, expires int64
				if err := blocker.QueryRowContext(ctx, "SELECT CONNECTION_ID(), expires_at FROM assignments"+key+" FOR UPDATE").Scan(&id, &expires); err != nil {
					t.Fatal(err)
				}
				close(feed)
				observed := false
				for {
					var now int64
					var blocked bool
					err := blocker.QueryRowContext(ctx, `SELECT UNIX_TIMESTAMP(), EXISTS(
						SELECT 1 FROM performance_schema.data_lock_waits w
						JOIN performance_schema.threads t ON t.THREAD_ID=w.BLOCKING_THREAD_ID
						WHERE t.PROCESSLIST_ID=?)`, id).Scan(&now, &blocked)
					if err != nil {
						t.Fatal(err)
					}
					if now >= expires {
						break
					}
					observed = observed || blocked
					select {
					case <-done:
						t.Fatalf("finished under lock: %v", result)
					case <-time.After(25 * time.Millisecond):
					}
				}
				if !observed {
					t.Fatal("publication did not block before expiry")
				}
				if err := blocker.Rollback(); err != nil {
					t.Fatal(err)
				}
			} else {
				close(feed)
			}
			select {
			case <-done:
			case <-ctx.Done():
				t.Fatal("no rejection before renewal")
			}
			if !errors.Is(result, store.ErrInvalidClusterLease) || h.Viewers() != 0 {
				t.Fatalf("publication not fenced: %v viewers=%d", result, h.Viewers())
			}
			if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
				t.Fatalf("rejected remux left files: %v %v", entries, err)
			}
		})
	}
}
