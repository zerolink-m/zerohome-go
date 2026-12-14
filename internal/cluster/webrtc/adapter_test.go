package webrtc

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/recording"
	"github.com/zerolink-m/zerohome-go/internal/cluster/runtime"
	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/httpapi"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/recorder"
	"github.com/zerolink-m/zerohome-go/internal/media/relay"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type repository struct{}

func (repository) TryAcquireClusterLease(_ context.Context, fn string, id int64, node, holder string, ttl int64) (*store.ClusterLease, error) {
	return &store.ClusterLease{Function: fn, ResourceID: id, OwnerNodeID: node, Holder: holder, Generation: 42, ExpiresAt: time.Now().Unix() + ttl}, nil
}
func (repository) RenewClusterLease(context.Context, store.ClusterLease, int64, *bool) (*store.ClusterLease, error) {
	return nil, nil // ownership lost
}
func (repository) ReleaseClusterLease(context.Context, store.ClusterLease) (bool, error) {
	return true, nil
}

func runWorker(t *testing.T, factory runtime.Factory) error {
	t.Helper()
	r, err := worker.New(repository{}, worker.Config{NodeID: "node", Holder: "holder", TTL: 5 * time.Second, RenewInterval: time.Second, StopTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	return r.Run(ctx, worker.Key{Function: "ingest", ResourceID: 7}, runtime.TaskHooks(factory, stop))
}

func TestSharedLiveInput(t *testing.T) {
	for _, mode := range []string{"lease loss", "reset", "encoder failure"} {
		t.Run(mode, func(t *testing.T) {
			h := ingest.New(0, 0)
			gen := h.Reset(nil)
			other := h.Subscribe(true)
			defer other.Close()
			if err := h.FeedRemote(gen, []byte("init"), nil); err != nil {
				t.Fatal(err)
			}
			var producer relay.Producer
			var input *httpapi.WebRTCEncoderInput
			audio := mode != "reset"
			a, err := New("node", 7, h, gen, func(p relay.Producer) (Input, error) {
				producer = p
				current, ok := worker.CurrentLease(p.LeaseContext)
				if !ok || p.Lease != current || p.Generation != gen || p.Hub != h {
					return nil, errors.New("incorrect producer")
				}
				_, in, err := httpapi.NewWithLiveWebRTC("", &store.Store{}, httpapi.AuthConfig{}, httpapi.MediaConfig{}, httpapi.LiveWebRTC{
					Producer: p, NodeID: "node", Holder: "holder", Audio: audio,
					Authorize: func(context.Context, int64, httpapi.WebRTCAccess) error { return errors.New("no viewers") },
				})
				input = in
				return in, err
			})
			if err != nil {
				t.Fatal(err)
			}
			failure := errors.New("encoder failed")
			joined := false
			a.encode = func(ctx context.Context, s *ingest.Subscription, video func([]byte, time.Duration) error, opus func([]byte) error) error {
				if b, err := s.Next(ctx); err != nil || string(b) != "init" || h.Viewers() != 2 || (opus != nil) != audio {
					return errors.New("wrong subscription or sinks")
				}
				if err := video([]byte{0}, time.Second/20); err != nil {
					return err
				}
				if audio {
					if err := opus([]byte{1}); err != nil {
						return err
					}
				}
				defer func() { joined = true }()
				switch mode {
				case "encoder failure":
					return failure
				case "reset":
					h.Reset(nil)
				}
				<-ctx.Done()
				return ctx.Err()
			}
			factory, err := recording.WithRecording(a.Run, "node", "", map[int64]*ingest.Hub{7: h}, nil, recorder.Rotation{}, time.Millisecond*100)
			if err != nil {
				t.Fatal(err)
			}
			err = runWorker(t, factory)
			want := map[string]error{"lease loss": worker.ErrLeaseLost, "reset": context.Canceled, "encoder failure": failure}[mode]
			if !errors.Is(err, want) || !joined {
				t.Fatalf("worker returned %v, joined=%v", err, joined)
			}
			if producer.LeaseContext.Err() == nil || input.WriteVP8([]byte{0}, time.Second/20) == nil {
				t.Fatal("input not fenced")
			}
			if mode != "reset" && (h.Generation().ID != gen || h.Viewers() != 1 || other.Err() != nil) {
				t.Fatal("shared consumer disrupted")
			}
		})
	}
}

func TestPartialBindingIsTerminal(t *testing.T) {
	h := ingest.New(0, 0)
	gen := h.Reset(nil)
	failure := errors.New("partial bind")
	var bound context.Context
	a, err := New("node", 7, h, gen, func(p relay.Producer) (Input, error) {
		bound = p.LeaseContext
		return nil, failure
	})
	if err != nil {
		t.Fatal(err)
	}
	err = runWorker(t, func(ctx context.Context, l store.ClusterLease) (func(context.Context) error, error) {
		return func(work context.Context) error {
			err := a.Run(work, l, h)
			if err != failure || bound.Err() == nil || work.Err() != nil {
				t.Errorf("partial binding not independently fenced: %v", err)
			}
			if a.Run(work, l, h) != worker.ErrBusy {
				t.Error("reused a partially bound input")
			}
			return err
		}, nil
	})
	if !errors.Is(err, failure) {
		t.Fatal(err)
	}
}

func TestRejectMismatchesBeforeBinding(t *testing.T) {
	h, other := ingest.New(0, 0), ingest.New(0, 0)
	gen := h.Reset(nil)
	other.Reset(nil)
	bind := func(relay.Producer) (Input, error) { t.Error("unexpected binding"); return nil, nil }
	if _, err := New("node", 7, h, gen+1, bind); !errors.Is(err, ingest.ErrStaleProducer) {
		t.Fatal(err)
	}
	a, err := New("node", 7, h, gen, bind)
	if err != nil {
		t.Fatal(err)
	}
	checked := errors.New("checked")
	err = runWorker(t, func(ctx context.Context, l store.ClusterLease) (func(context.Context) error, error) {
		for _, change := range []func(*store.ClusterLease){
			func(v *store.ClusterLease) { v.Function = "motion" }, func(v *store.ClusterLease) { v.ResourceID++ },
			func(v *store.ClusterLease) { v.Holder = "another" }, func(v *store.ClusterLease) { v.OwnerNodeID = "another" },
			func(v *store.ClusterLease) { v.Generation++ }, func(v *store.ClusterLease) { v.ExpiresAt++ },
		} {
			bad := l
			change(&bad)
			if a.Run(ctx, bad, h) == nil {
				t.Error("accepted bad lease")
			}
		}
		if a.Run(t.Context(), l, h) != worker.ErrFenced || a.Run(ctx, l, other) != store.ErrInvalidClusterLease {
			t.Error("accepted unrelated context or hub")
		}
		h.Reset(nil)
		if a.Run(ctx, l, h) != ingest.ErrStaleProducer {
			t.Error("followed replacement generation")
		}
		return nil, checked
	})
	if !errors.Is(err, checked) {
		t.Fatal(err)
	}
}
