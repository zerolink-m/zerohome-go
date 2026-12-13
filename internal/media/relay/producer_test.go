package relay

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

func producerLease() store.ClusterLease {
	return store.ClusterLease{Function: "ingest", ResourceID: 7, OwnerNodeID: "owner", Holder: "worker", Generation: 42, ExpiresAt: time.Now().Unix() + 10}
}

func producerServer(t *testing.T, p Producer) SubscriptionServer {
	t.Helper()
	s, err := NewProducerServer("owner", "worker", "pipe-fixture-secret", p)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// The first renewal reports a lost lease, without touching the camera Hub.
type losingLease struct{}

func (losingLease) TryAcquireClusterLease(context.Context, string, int64, string, string, int64) (*store.ClusterLease, error) {
	l := producerLease()
	return &l, nil
}
func (losingLease) RenewClusterLease(context.Context, store.ClusterLease, int64, *bool) (*store.ClusterLease, error) {
	return nil, nil
}
func (losingLease) ReleaseClusterLease(context.Context, store.ClusterLease) (bool, error) {
	return false, errors.New("unexpected release")
}

func TestProducerWorkerFence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runner, err := worker.New(losingLease{}, worker.Config{NodeID: "owner", Holder: "worker", TTL: 10 * time.Second, RenewInterval: time.Second, StopTimeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		h := ingest.New(0, 0)
		started := make(chan Producer, 1)
		stopped := make(chan error, 1)
		go func() {
			stopped <- runner.Run(t.Context(), worker.Key{Function: "ingest", ResourceID: 7}, worker.Hooks{
				Start: func(ctx context.Context, l store.ClusterLease) error {
					started <- Producer{ctx, l, h, h.Reset(nil)}
					return nil
				},
				Stop: func(context.Context, store.ClusterLease) error { return nil },
			})
		}()
		p := awaitRelay(t, started)
		cfg := producerServer(t, p)
		init, key, delta := relayTestInit(), relayTestFragment(1, 10, false), relayTestFragment(2, 10, true)
		if err := h.Feed(p.Generation, append(init, key...)); err != nil {
			t.Fatal(err)
		}
		client, done := startSubscriptionPipe(t, t.Context(), cfg, cfg.Secret)
		sendSubscriptionFrame(t, client, TypeSubscribe, 1, EncodeSubscribe(7))
		wantSubscriptionFrame(t, client, TypeState, 1, []byte(StateOnline))
		wantSubscriptionFrame(t, client, TypeInit, 1, init)
		wantSubscriptionFrame(t, client, TypeFragment, 1, key)
		if err := h.Feed(p.Generation, delta); err != nil {
			t.Fatal(err)
		}
		wantSubscriptionFrame(t, client, TypeFragment, 1, delta)
		if h.Viewers() != 1 {
			t.Fatal("not a Hub viewer")
		}
		if err := awaitRelay(t, stopped); !errors.Is(err, worker.ErrLeaseLost) {
			t.Fatalf("worker: %v", err)
		}
		wantSubscriptionFrame(t, client, TypeReset, 1, []byte(ErrorNotOwner))
		wantSubscriptionFrame(t, client, TypeError, 1, []byte(ErrorNotOwner))
		sendSubscriptionFrame(t, client, TypeSubscribe, 1, EncodeSubscribe(7))
		wantSubscriptionFrame(t, client, TypeError, 1, []byte(ErrorNotOwner))
		if h.Viewers() != 0 || cfg.Owns(t.Context(), 7) {
			t.Fatal("lease loss left producer attached")
		}
		client.Close()
		awaitRelay(t, done)
	})
}

func TestProducerDropsQueuedGeneration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := ingest.New(0, 0)
		gen := h.Reset(nil)
		cfg := producerServer(t, Producer{t.Context(), producerLease(), h, gen})
		client, done := startSubscriptionPipe(t, t.Context(), cfg, cfg.Secret)
		sendSubscriptionFrame(t, client, TypeSubscribe, 1, EncodeSubscribe(7))
		synctest.Wait()
		if h.Viewers() != 1 {
			t.Fatal("missing viewer before init")
		}
		if err := h.Feed(gen, append(relayTestInit(), relayTestFragment(1, 10, false)...)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait() // state in Write; init and keyframe queued behind it
		if err := h.Feed(h.Reset(nil), append(relayTestInit(), relayTestFragment(2, 10, false)...)); err != nil {
			t.Fatal(err)
		}
		wantSubscriptionFrame(t, client, TypeState, 1, []byte(StateOnline))
		wantSubscriptionFrame(t, client, TypeReset, 1, []byte(ErrorNotOwner))
		wantSubscriptionFrame(t, client, TypeError, 1, []byte(ErrorNotOwner))
		if _, _, err := cfg.OpenMedia(t.Context(), 7); !errors.Is(err, errNotOwner) || h.Viewers() != 0 {
			t.Fatal("attached to replacement")
		}
		client.Close()
		awaitRelay(t, done)
	})
}

func TestProducerOversizedReplayStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := ingest.New(0, 0)
		p := Producer{t.Context(), producerLease(), h, h.Reset(nil)}
		cfg := producerServer(t, p)
		cfg.BufferBytes = 256
		if err := h.Feed(p.Generation, append(relayTestInit(), relayTestFragment(1, 300, false)...)); err != nil {
			t.Fatal(err)
		}
		client, done := startSubscriptionPipe(t, t.Context(), cfg, cfg.Secret)
		sendSubscriptionFrame(t, client, TypeSubscribe, 1, EncodeSubscribe(7))
		synctest.Wait()
		if h.Viewers() != 0 {
			t.Fatal("oversized replay still attached")
		}
		for range 4 {
			f, err := ReadFrame(client)
			if err != nil {
				t.Fatal(err)
			}
			if f.Type == TypeError && string(f.Payload) == "overflow" {
				client.Close()
				awaitRelay(t, done)
				return
			}
		}
		t.Fatal("missing terminal overflow")
	})
}

func TestProducerBounds(t *testing.T) {
	h := ingest.New(0, 128)
	p := Producer{t.Context(), producerLease(), h, h.Reset(nil)}
	cfg := producerServer(t, p)
	for _, change := range []func(*Producer){
		func(p *Producer) { p.Lease.Function = "motion" }, func(p *Producer) { p.Lease.OwnerNodeID = "other" },
		func(p *Producer) { p.Lease.Holder = "another" }, func(p *Producer) { p.Lease.Generation = 0 },
		func(p *Producer) { p.Lease.ExpiresAt = 1 }, func(p *Producer) { p.Generation++ },
		func(p *Producer) { p.Lease.ResourceID = 1<<32 + 7 }, func(p *Producer) { p.LeaseContext = context.Background() },
	} {
		bad := p
		change(&bad)
		if _, err := NewProducerServer("owner", "worker", "secret", bad); err == nil {
			t.Fatal("accepted invalid producer")
		}
	}
	if cfg.Owns(t.Context(), 8) {
		t.Fatal("owned unknown camera")
	}
	var subs []MediaSubscription
	for range defaultRelayChannels {
		s, _, err := cfg.OpenMedia(t.Context(), 7)
		if err != nil {
			t.Fatal(err)
		}
		subs = append(subs, s)
	}
	if _, _, err := cfg.OpenMedia(t.Context(), 7); err == nil || h.Viewers() != defaultRelayChannels {
		t.Fatal("unbounded subscribers")
	}
	if err := h.Feed(p.Generation, append(relayTestInit(), relayTestFragment(1, 150, false)...)); err != nil {
		t.Fatal(err)
	}
	for _, s := range subs {
		var reset *MediaReset
		if e, err := s.Next(t.Context()); !errors.As(err, &reset) || reset.Reason != "overflow" || len(e.Data) > 0 {
			t.Fatalf("overflow: %v", err)
		}
		s.Close()
		s.Close()
	}
	if _, _, err := cfg.OpenMedia(t.Context(), 7); !errors.Is(err, ingest.ErrOverflow) || h.Viewers() != 0 {
		t.Fatal("unusable replay was retained")
	}
}
