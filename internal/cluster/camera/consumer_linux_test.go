package camera_test

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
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
)

type repository struct {
	acquired, released int
	lose               bool
}

func (r *repository) TryAcquireClusterLease(_ context.Context, fn string, id int64, node, holder string, ttl int64) (*store.ClusterLease, error) {
	r.acquired++
	return &store.ClusterLease{Function: fn, ResourceID: id, OwnerNodeID: node, Holder: holder, Generation: 42, ExpiresAt: time.Now().Unix() + ttl}, nil
}
func (r *repository) RenewClusterLease(_ context.Context, l store.ClusterLease, ttl int64, _ *bool) (*store.ClusterLease, error) {
	if r.lose {
		return nil, nil
	}
	l.ExpiresAt = time.Now().Unix() + ttl
	return &l, nil
}
func (r *repository) ReleaseClusterLease(context.Context, store.ClusterLease) (bool, error) {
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
