package runtime

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type handoffFake struct {
	fakeRepo
	h                store.CameraHandoff
	ready            bool
	checks, requests int
	validationErr    error
}

func (f *handoffFake) ReserveCameraHandoff(_ context.Context, function string, wanted []int64, receiver string, ttl, renew, heartbeat int64) (*store.CameraHandoff, error) {
	if function != "motion" || !slices.Equal(wanted, []int64{12}) || receiver != "node" || ttl != 10 || renew != 1 || heartbeat != 3 {
		return nil, errors.New("wrong reservation arguments")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests++
	if f.h.ReceiverNodeID == receiver {
		return &f.h, nil
	}
	return nil, nil
}

func (f *handoffFake) OutgoingCameraHandoffs(context.Context, string, string) ([]store.CameraHandoff, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return []store.CameraHandoff{f.h}, nil
}

func (f *handoffFake) CheckCameraDrain(_ context.Context, h store.CameraHandoff, heartbeat int64) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.checks++
	return heartbeat == 3 && f.ready && h == f.h && h.ExpiresAt > time.Now().Unix(), f.validationErr
}

func (f *handoffFake) ReleaseCameraHandoff(ctx context.Context, h store.CameraHandoff, heartbeat int64) (bool, error) {
	ok, err := f.CheckCameraDrain(ctx, h, heartbeat)
	if ok && err == nil {
		f.record("transfer", h.Source)
	}
	return ok, err
}

func (f *handoffFake) TryAcquireCameraLease(ctx context.Context, function string, id int64, node, holder string, ttl, heartbeat int64) (*store.ClusterLease, error) {
	if heartbeat != 3 {
		return nil, errors.New("wrong heartbeat")
	}
	return f.TryAcquireClusterLease(ctx, function, id, node, holder, ttl)
}

func startHandoff(t *testing.T, f *handoffFake, hooks worker.Hooks) (context.CancelFunc, <-chan error) {
	t.Helper()
	rt, err := New(f, Config{
		Worker:   worker.Config{NodeID: "node", Holder: "test-holder", TTL: 10 * time.Second, RenewInterval: time.Second, StopTimeout: 2 * time.Second},
		Interval: pass, SnapshotTimeout: 50 * time.Millisecond, HandoffHeartbeatInterval: 3 * time.Second,
	}, func(context.Context) (Snapshot, error) {
		return Snapshot{Enabled: map[string]bool{"motion": true}, CameraIDs: map[string][]int64{"motion": {12, 12}}}, nil
	}, map[string]worker.Hooks{"motion": hooks})
	if err != nil {
		t.Fatal(err)
	}
	cancel, done := run(rt)
	synctest.Wait()
	return cancel, done
}

func TestHandoffOptIn(t *testing.T) {
	cfg := Config{Worker: worker.Config{NodeID: "node", TTL: 10 * time.Second, RenewInterval: time.Second, StopTimeout: time.Second}, Interval: pass, SnapshotTimeout: pass}
	snapshot := func(context.Context) (Snapshot, error) { return Snapshot{}, nil }
	repo := new(handoffFake)
	rt, err := New(repo, cfg, snapshot, nil)
	if err != nil || rt.handoffs != nil {
		t.Fatalf("unexpected default handoff mode: %v", err)
	}
	cfg.HandoffHeartbeatInterval = time.Millisecond
	if _, err := New(repo, cfg, snapshot, nil); err == nil {
		t.Fatal("accepted fractional heartbeat")
	}
	cfg.HandoffHeartbeatInterval = time.Second
	if _, err := New(new(fakeRepo), cfg, snapshot, nil); err == nil {
		t.Fatal("accepted lease-only repository")
	}
	if _, err := New(store.ClusterLeaseDBClock{}, cfg, snapshot, nil); err != nil {
		t.Fatal(err)
	}
}

func TestCameraDrainFences(t *testing.T) {
	for _, outcome := range []string{"success", "expired during stop", "stale during stop", "stop failed"} {
		t.Run(outcome, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := &handoffFake{ready: true}
				finish := make(chan struct{})
				hooks := f.hooks()
				hooks.Stop = func(_ context.Context, lease store.ClusterLease) error {
					f.record("stop", lease)
					<-finish
					if outcome == "stop failed" {
						return errors.New("unconfirmed")
					}
					return nil
				}
				cancel, done := startHandoff(t, f, hooks)
				defer cancel()
				f.assertActions(t, "motion", 12, "acquire", "start")
				lease := f.events[0].lease
				h := store.CameraHandoff{Source: lease, ReceiverNodeID: "peer", ExpiresAt: time.Now().Unix() + 30}
				step := func(ready bool, err error) {
					f.mu.Lock()
					f.h, f.ready, f.validationErr = h, ready, err
					f.mu.Unlock()
					waitPass()
				}
				h.Source.Generation++
				step(true, nil)
				h.Source = lease
				h.Source.Holder = "another-process"
				step(true, nil)
				if f.checks != 0 {
					t.Fatal("considered a different local token")
				}
				h.Source = lease
				step(false, nil)
				h.ExpiresAt = time.Now().Unix()
				step(true, nil)
				h.ExpiresAt += 30
				step(true, errors.New("unavailable"))
				f.assertActions(t, "motion", 12, "acquire", "start")
				if outcome == "expired during stop" {
					h.ExpiresAt = time.Now().Unix() + 1
				}
				step(true, nil)
				waitPass()
				f.assertActions(t, "motion", 12, "acquire", "start", "stop")
				if outcome == "stale during stop" {
					f.ready = false
				}
				if outcome == "expired during stop" {
					time.Sleep(time.Second)
					synctest.Wait()
				}
				close(finish)
				synctest.Wait()
				cancel()
				assertCanceled(t, done)
				want := []string{"acquire", "start", "stop"}
				if outcome == "success" {
					want = append(want, "transfer")
				}
				f.assertActions(t, "motion", 12, want...)
			})
		})
	}
}

func TestReservationCannotStartReceiver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &handoffFake{h: store.CameraHandoff{ReceiverNodeID: "node", Source: store.ClusterLease{OwnerNodeID: "donor", Generation: 6, Function: "motion", ResourceID: 12}}}
		f.acquire = func(store.ClusterLease) bool { f.mu.Lock(); defer f.mu.Unlock(); return f.ready }
		cancel, done := startHandoff(t, f, f.hooks())
		defer cancel()
		waitPass()
		if f.requests != 2 {
			t.Fatalf("requests: %d", f.requests)
		}
		f.assertActions(t, "motion", 12, "acquire", "acquire")
		f.mu.Lock()
		f.ready = true
		f.mu.Unlock()
		waitPass()
		waitPass()
		cancel()
		assertCanceled(t, done)
		f.assertActions(t, "motion", 12, "acquire", "acquire", "acquire", "start", "stop", "release")
	})
}
