package runtime

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const pass = 100 * time.Millisecond

type leaseEvent struct {
	action string
	lease  store.ClusterLease
}

// A scripted repository, not a second implementation of lease ownership.
type fakeRepo struct {
	mu      sync.Mutex
	events  []leaseEvent
	acquire func(store.ClusterLease) bool
	renew   func(store.ClusterLease) bool
}

func (r *fakeRepo) record(action string, lease store.ClusterLease) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, leaseEvent{action, lease})
}

func (r *fakeRepo) TryAcquireClusterLease(_ context.Context, function string, id int64, node, holder string, ttl int64) (*store.ClusterLease, error) {
	lease := store.ClusterLease{Function: function, ResourceID: id, OwnerNodeID: node, Holder: holder, ExpiresAt: time.Now().Unix() + ttl, Generation: 7}
	r.record("acquire", lease)
	if r.acquire != nil && !r.acquire(lease) {
		return nil, nil
	}
	return &lease, nil
}

func (r *fakeRepo) RenewClusterLease(_ context.Context, lease store.ClusterLease, ttl int64, _ *bool) (*store.ClusterLease, error) {
	r.record("renew", lease)
	if r.renew != nil && !r.renew(lease) {
		return nil, nil
	}
	lease.ExpiresAt = time.Now().Unix() + ttl
	return &lease, nil
}

func (r *fakeRepo) ReleaseClusterLease(_ context.Context, lease store.ClusterLease) (bool, error) {
	r.record("release", lease)
	return true, nil
}

func (r *fakeRepo) assertActions(t *testing.T, function string, id int64, want ...string) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	var got []string
	var grant store.ClusterLease
	for _, e := range r.events {
		if e.lease.Function != function || e.lease.ResourceID != id {
			continue
		}
		got = append(got, e.action)
		if e.action == "acquire" {
			grant = e.lease
			if grant.OwnerNodeID != "node" || grant.Holder != "test-holder" {
				t.Errorf("unexpected ownership token: %+v", grant)
			}
		} else if e.lease != grant {
			t.Errorf("%s token = %+v, want %+v", e.action, e.lease, grant)
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("%s/%d actions = %v, want %v", function, id, got, want)
	}
}

func (r *fakeRepo) hooks() worker.Hooks {
	return worker.Hooks{
		Start: func(_ context.Context, lease store.ClusterLease) error { r.record("start", lease); return nil },
		Stop:  func(_ context.Context, lease store.ClusterLease) error { r.record("stop", lease); return nil },
	}
}

func newRuntime(t *testing.T, repo *fakeRepo, source SnapshotFunc, hooks map[string]worker.Hooks, report func(error)) *Runtime {
	t.Helper()
	rt, err := New(repo, Config{
		Worker:          worker.Config{NodeID: "node", Holder: "test-holder", TTL: 10 * time.Second, RenewInterval: time.Second, StopTimeout: 2 * time.Second},
		Interval:        pass,
		SnapshotTimeout: 50 * time.Millisecond,
		OnError:         report,
	}, source, hooks)
	if err != nil {
		t.Fatal(err)
	}
	return rt
}

func run(rt *Runtime) (context.CancelFunc, <-chan error) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- rt.Run(ctx) }()
	return cancel, done
}

func waitPass() {
	time.Sleep(pass)
	synctest.Wait()
}

func assertCanceled(t *testing.T, done <-chan error) {
	t.Helper()
	if err := <-done; err != context.Canceled {
		t.Fatalf("Run returned %v, want context.Canceled", err)
	}
}

func TestReconcileSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		repo := new(fakeRepo)
		var snapshot atomic.Pointer[Snapshot]
		snapshot.Store(&Snapshot{
			Enabled:   map[string]bool{"ingest": true, "motion": true, "healthcheck": true, "notify": true},
			CameraIDs: map[string][]int64{"ingest": {2, 1, 2}, "motion": {5}},
		})
		var calls atomic.Int32
		rt := newRuntime(t, repo, func(context.Context) (Snapshot, error) {
			calls.Add(1)
			return *snapshot.Load(), nil
		}, map[string]worker.Hooks{"ingest": repo.hooks(), "motion": repo.hooks(), "healthcheck": repo.hooks(), "notify": repo.hooks()}, nil)
		if calls.Load() != 0 {
			t.Fatal("construction fetched a snapshot")
		}
		repo.assertActions(t, "ingest", 1)
		cancel, done := run(rt)
		defer cancel()
		synctest.Wait()
		if got := calls.Load(); got != 1 {
			t.Fatalf("initial calls = %d, want 1", got)
		}
		repo.assertActions(t, "ingest", 1, "acquire", "start")
		repo.assertActions(t, "ingest", 2, "acquire", "start")
		repo.assertActions(t, "motion", 5, "acquire", "start")
		repo.assertActions(t, "healthcheck", 0, "acquire", "start")
		repo.assertActions(t, "notify", 0)

		// Removed and disabled jobs stop; unknown camera selection retains work.
		enabled := map[string]bool{"ingest": true, "motion": true}
		snapshot.Store(&Snapshot{Enabled: enabled, CameraIDs: map[string][]int64{"ingest": {3, 2}}})
		waitPass()
		repo.assertActions(t, "ingest", 1, "acquire", "start", "stop", "release")
		repo.assertActions(t, "healthcheck", 0, "acquire", "start", "stop", "release")
		repo.assertActions(t, "ingest", 3, "acquire", "start")
		repo.assertActions(t, "ingest", 2, "acquire", "start")
		repo.assertActions(t, "motion", 5, "acquire", "start")

		snapshot.Store(&Snapshot{Enabled: enabled, CameraIDs: map[string][]int64{"ingest": {3, 2}, "motion": nil}})
		waitPass()
		repo.assertActions(t, "motion", 5, "acquire", "start", "stop", "release")
		cancel()
		assertCanceled(t, done)
		repo.assertActions(t, "ingest", 2, "acquire", "start", "stop", "release")
		repo.assertActions(t, "ingest", 3, "acquire", "start", "stop", "release")
	})
}

func TestDrainingKeyCannotRestartAndShutdownJoins(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		repo := new(fakeRepo)
		var desired atomic.Bool
		desired.Store(true)
		allowStop := make(chan struct{}, 1)
		defer close(allowStop)
		hooks := repo.hooks()
		hooks.Stop = func(_ context.Context, lease store.ClusterLease) error {
			repo.record("stopping", lease)
			<-allowStop
			repo.record("stop", lease)
			return nil
		}
		rt := newRuntime(t, repo, func(context.Context) (Snapshot, error) {
			return Snapshot{Enabled: map[string]bool{"healthcheck": desired.Load()}}, nil
		}, map[string]worker.Hooks{"healthcheck": hooks}, nil)
		cancel, done := run(rt)
		defer cancel()
		synctest.Wait()
		desired.Store(false)
		waitPass()
		repo.assertActions(t, "healthcheck", 0, "acquire", "start", "stopping")
		desired.Store(true)
		waitPass()
		waitPass()
		repo.assertActions(t, "healthcheck", 0, "acquire", "start", "stopping")
		if err := rt.Run(t.Context()); err != ErrRunning {
			t.Fatalf("concurrent Run = %v, want ErrRunning", err)
		}

		allowStop <- struct{}{}
		synctest.Wait()
		waitPass()
		repo.assertActions(t, "healthcheck", 0, "acquire", "start", "stopping", "stop", "release", "acquire", "start")
		cancel()
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("Run returned %v before stop confirmation", err)
		default:
		}
		allowStop <- struct{}{}
		assertCanceled(t, done)
		repo.assertActions(t, "healthcheck", 0, "acquire", "start", "stopping", "stop", "release", "acquire", "start", "stopping", "stop", "release")
	})
}

func TestSnapshotErrorAndTimeoutDoNotChangeWorkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		repo := new(fakeRepo)
		sourceErr := errors.New("selector failed")
		var reports []error
		var mode atomic.Int32
		rt := newRuntime(t, repo, func(ctx context.Context) (Snapshot, error) {
			switch mode.Load() {
			case 0:
				return Snapshot{Enabled: map[string]bool{"healthcheck": true}}, nil
			case 1:
				return Snapshot{}, sourceErr
			case 2:
				<-ctx.Done()
				// A late success is still invalid and must not remove work.
				return Snapshot{}, nil
			default:
				return Snapshot{}, nil
			}
		}, map[string]worker.Hooks{"healthcheck": repo.hooks()}, func(err error) { reports = append(reports, err) })
		cancel, done := run(rt)
		defer cancel()
		synctest.Wait()
		mode.Store(1)
		waitPass()
		mode.Store(2)
		waitPass()
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		repo.assertActions(t, "healthcheck", 0, "acquire", "start")
		if len(reports) != 2 || !errors.Is(reports[0], sourceErr) || !errors.Is(reports[1], context.DeadlineExceeded) {
			t.Fatalf("reports = %v, want selector failure then deadline", reports)
		}
		mode.Store(3)
		waitPass()
		repo.assertActions(t, "healthcheck", 0, "acquire", "start", "stop", "release")
		cancel()
		assertCanceled(t, done)
	})
}

func TestRefusedAndLostLeaseRetryOnLaterPass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		attempts := 0
		repo := &fakeRepo{
			acquire: func(store.ClusterLease) bool { attempts++; return attempts > 1 },
			renew:   func(store.ClusterLease) bool { return false },
		}
		var reports []error
		rt := newRuntime(t, repo, func(context.Context) (Snapshot, error) {
			return Snapshot{Enabled: map[string]bool{"healthcheck": true}}, nil
		}, map[string]worker.Hooks{"healthcheck": repo.hooks()}, func(err error) { reports = append(reports, err) })
		cancel, done := run(rt)
		defer cancel()
		synctest.Wait()
		repo.assertActions(t, "healthcheck", 0, "acquire")
		waitPass()
		repo.assertActions(t, "healthcheck", 0, "acquire", "acquire", "start")

		// Observe the lost renewal after the next two reconciliation passes so
		// a pass at the exact same instant as renewal need not win the race.
		time.Sleep(time.Second + 2*pass)
		synctest.Wait()
		repo.assertActions(t, "healthcheck", 0, "acquire", "acquire", "start", "renew", "stop", "acquire", "start")
		if len(reports) != 1 || !errors.Is(reports[0], worker.ErrLeaseLost) {
			t.Fatalf("reports = %v, want lease loss only", reports)
		}
		cancel()
		assertCanceled(t, done)
		repo.assertActions(t, "healthcheck", 0, "acquire", "acquire", "start", "renew", "stop", "acquire", "start", "stop", "release")
	})
}
