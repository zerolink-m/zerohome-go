package worker

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

// synctest drives the same clock used by time.Now, timers and context
// deadlines, without sleeping or depending on real wall-clock scheduling.
type testRepo struct {
	acquire func(context.Context, store.ClusterLease) (*store.ClusterLease, error)
	renew   func(context.Context, store.ClusterLease, int64, int64) (bool, error)
	release func(context.Context, store.ClusterLease, *int64) (bool, error)
}

func (r testRepo) TryAcquireClusterLease(ctx context.Context, function string, rid int64, node, holder string, ttl int64) (*store.ClusterLease, error) {
	lease := store.ClusterLease{Function: function, ResourceID: rid, OwnerNodeID: node, Holder: holder, Generation: 7, ExpiresAt: time.Now().Unix() + ttl}
	if r.acquire != nil {
		return r.acquire(ctx, lease)
	}
	return &lease, nil
}

func (r testRepo) RenewClusterLease(ctx context.Context, lease store.ClusterLease, ttl int64, _ *bool) (*store.ClusterLease, error) {
	now := time.Now().Unix()
	if r.renew != nil {
		if ok, err := r.renew(ctx, lease, ttl, now); err != nil || !ok {
			return nil, err
		}
	}
	lease.ExpiresAt = now + ttl
	return &lease, nil
}

func (r testRepo) ReleaseClusterLease(ctx context.Context, lease store.ClusterLease) (bool, error) {
	if r.release != nil {
		now := time.Now().Unix()
		return r.release(ctx, lease, &now)
	}
	return true, nil
}

var testKey = Key{Function: "motion", ResourceID: 42}

func testRunner(t *testing.T, repo Repository) *Runner {
	t.Helper()
	r, err := New(repo, Config{NodeID: "test-node", Holder: "test-holder", TTL: 30 * time.Second, RenewInterval: 10 * time.Second, StopTimeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func begin(r *Runner, ctx context.Context, key Key, hooks Hooks) <-chan error {
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx, key, hooks) }()
	return done
}

func TestRenewAndReleaseAfterConfirmedStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		origin := time.Now()
		var started store.ClusterLease
		renewed := make(chan store.ClusterLease, 4)
		stopBegan, finishStop := make(chan struct{}), make(chan struct{})
		var released atomic.Int32
		r := testRunner(t, testRepo{
			renew: func(_ context.Context, lease store.ClusterLease, ttl, now int64) (bool, error) {
				if ttl != 30 || now != time.Now().Unix() {
					t.Errorf("renew TTL = %d, now = %d", ttl, now)
				}
				renewed <- lease
				return true, nil
			},
			release: func(ctx context.Context, lease store.ClusterLease, now *int64) (bool, error) {
				if ctx.Err() != nil || now == nil || *now != time.Now().Unix() || lease != started {
					t.Errorf("bad release: ctx=%v lease=%+v now=%v", ctx.Err(), lease, now)
				}
				released.Add(1)
				return true, nil
			},
		})
		hooks := Hooks{
			Start: func(_ context.Context, lease store.ClusterLease) error { started = lease; return nil },
			Stop: func(ctx context.Context, lease store.ClusterLease) error {
				if ctx.Err() != nil || lease != started {
					t.Errorf("bad stop: ctx=%v lease=%+v", ctx.Err(), lease)
				}
				close(stopBegan)
				<-finishStop
				return nil
			},
		}
		done := begin(r, ctx, testKey, hooks)
		first, second := <-renewed, <-renewed
		if first != started || second.ExpiresAt != origin.Unix()+40 || second.Generation != first.Generation {
			t.Fatalf("bad renewal tokens: %+v then %+v, started %+v", first, second, started)
		}
		cancel()
		<-stopBegan
		synctest.Wait()
		if released.Load() != 0 {
			t.Fatal("released before stop confirmation")
		}
		if err := r.Run(t.Context(), testKey, hooks); !errors.Is(err, ErrBusy) {
			t.Fatalf("duplicate run: %v", err)
		}
		close(finishStop)
		if err := <-done; !errors.Is(err, context.Canceled) || released.Load() != 1 {
			t.Fatalf("result=%v releases=%d", err, released.Load())
		}
	})
}

func TestFenceDespiteStalledRenewAndIgnoreLateSuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		origin := time.Now()
		finishRenew := make(chan struct{})
		var calls atomic.Int32
		var released atomic.Bool
		var work context.Context
		r := testRunner(t, testRepo{
			renew: func(_ context.Context, lease store.ClusterLease, _, _ int64) (bool, error) {
				if lease.ResourceID != testKey.ResourceID {
					return true, nil
				}
				calls.Add(1)
				<-finishRenew // Intentionally ignores cancellation.
				return true, nil
			},
			release: func(_ context.Context, lease store.ClusterLease, _ *int64) (bool, error) {
				if lease.ResourceID == testKey.ResourceID {
					released.Store(true)
				}
				return true, nil
			},
		})
		hooks := Hooks{
			Start: func(ctx context.Context, _ store.ClusterLease) error { work = ctx; return nil },
			Stop: func(_ context.Context, _ store.ClusterLease) error {
				if work.Err() == nil || time.Since(origin) != 20*time.Second {
					t.Errorf("stopped after %v with work ctx %v", time.Since(origin), work.Err())
				}
				return nil
			},
		}
		done := begin(r, t.Context(), testKey, hooks)
		time.Sleep(12 * time.Second)
		otherCtx, cancel := context.WithCancel(t.Context())
		other := begin(r, otherCtx, Key{Function: "motion", ResourceID: 43}, Hooks{
			Start: func(context.Context, store.ClusterLease) error { cancel(); return nil },
			Stop:  func(context.Context, store.ClusterLease) error { return nil },
		})
		if err := <-other; !errors.Is(err, context.Canceled) {
			t.Errorf("unrelated run: %v", err)
		}
		if err := <-done; !errors.Is(err, ErrFenced) {
			t.Errorf("stalled renew: %v", err)
		}
		if err := r.Run(t.Context(), testKey, hooks); !errors.Is(err, ErrBusy) {
			t.Errorf("reused a token while renew was in flight: %v", err)
		}
		close(finishRenew)
		synctest.Wait()
		if released.Load() || calls.Load() != 1 {
			t.Fatalf("release=%v renew calls=%d", released.Load(), calls.Load())
		}
	})
}

type unchangedExpiryRepo struct{ testRepo }

func (r unchangedExpiryRepo) RenewClusterLease(_ context.Context, lease store.ClusterLease, _ int64, _ *bool) (*store.ClusterLease, error) {
	return &lease, nil
}

func TestRenewalUsesPersistedExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		origin := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), 21*time.Second)
		defer cancel()
		r := testRunner(t, unchangedExpiryRepo{})
		err := r.Run(ctx, testKey, Hooks{
			Start: func(context.Context, store.ClusterLease) error { return nil },
			Stop:  func(context.Context, store.ClusterLease) error { return nil },
		})
		if !errors.Is(err, ErrFenced) || time.Since(origin) != 20*time.Second {
			t.Fatalf("result=%v at %v; want fence at the persisted expiry minus one interval", err, time.Since(origin))
		}
	})
}

func TestRefusedRenewStopsWithoutRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		origin := time.Now()
		var stopped bool
		r := testRunner(t, testRepo{
			renew: func(context.Context, store.ClusterLease, int64, int64) (bool, error) { return false, nil },
			release: func(context.Context, store.ClusterLease, *int64) (bool, error) {
				t.Error("released a lost lease")
				return false, nil
			},
		})
		if err := r.Run(t.Context(), testKey, Hooks{
			Start: func(context.Context, store.ClusterLease) error { return nil },
			Stop: func(context.Context, store.ClusterLease) error {
				stopped = true
				return nil
			},
		}); !errors.Is(err, ErrLeaseLost) || !stopped || time.Since(origin) != 10*time.Second {
			t.Fatalf("err=%v stopped=%v after %v", err, stopped, time.Since(origin))
		}
	})
}

func TestUnconfirmedStopDoesNotReleaseOrRestart(t *testing.T) {
	for _, stalls := range []bool{false, true} {
		name := "error"
		if stalls {
			name = "timeout"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				failure := errors.New("not stopped")
				finish := make(chan struct{})
				r := testRunner(t, testRepo{release: func(context.Context, store.ClusterLease, *int64) (bool, error) {
					t.Error("released without confirmation")
					return true, nil
				}})
				hooks := Hooks{
					Start: func(context.Context, store.ClusterLease) error { return errors.New("partial start") },
					Stop: func(context.Context, store.ClusterLease) error {
						if stalls {
							<-finish
							return nil
						}
						return failure
					},
				}
				err := r.Run(t.Context(), testKey, hooks)
				if stalls {
					failure = context.DeadlineExceeded
				}
				close(finish)
				if !errors.Is(err, failure) {
					t.Errorf("got %v, want %v", err, failure)
				}
				if err := r.Run(t.Context(), testKey, hooks); !errors.Is(err, ErrBusy) {
					t.Errorf("restarted after unconfirmed stop: %v", err)
				}
			})
		})
	}
}

func TestLateStartStillGetsStopButNeverReleases(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		started, finishStart, stopped := make(chan struct{}), make(chan struct{}), make(chan struct{})
		r := testRunner(t, testRepo{release: func(context.Context, store.ClusterLease, *int64) (bool, error) {
			t.Error("released after stop confirmation timed out")
			return true, nil
		}})
		hooks := Hooks{
			Start: func(context.Context, store.ClusterLease) error {
				close(started)
				<-finishStart
				return nil
			},
			Stop: func(ctx context.Context, _ store.ClusterLease) error {
				if ctx.Err() != nil {
					t.Errorf("late cleanup got canceled context: %v", ctx.Err())
				}
				close(stopped)
				return nil
			},
		}
		done := begin(r, ctx, testKey, hooks)
		<-started
		cancel()
		if err := <-done; !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("run after stalled start: %v", err)
		}
		close(finishStart)
		<-stopped
		if err := r.Run(t.Context(), testKey, hooks); !errors.Is(err, ErrBusy) {
			t.Errorf("restarted after late stop: %v", err)
		}
	})
}

func TestFenceCancelsStartBeforeStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		origin := time.Now()
		var startExited bool
		var stopped bool
		r := testRunner(t, testRepo{
			renew: func(context.Context, store.ClusterLease, int64, int64) (bool, error) {
				return false, errors.New("DB unavailable")
			},
			release: func(context.Context, store.ClusterLease, *int64) (bool, error) {
				t.Error("released after fencing")
				return false, nil
			},
		})
		err := r.Run(t.Context(), testKey, Hooks{
			Start: func(ctx context.Context, _ store.ClusterLease) error {
				<-ctx.Done()
				if time.Since(origin) != 20*time.Second {
					t.Errorf("start canceled after %v", time.Since(origin))
				}
				startExited = true
				return ctx.Err()
			},
			Stop: func(context.Context, store.ClusterLease) error {
				if !startExited {
					t.Error("Stop ran before Start exited")
				}
				stopped = true
				return nil
			},
		})
		if !errors.Is(err, ErrFenced) || !stopped {
			t.Fatalf("err=%v stopped=%v", err, stopped)
		}
	})
}

func TestNoStartWithoutTimelyAcquisition(t *testing.T) {
	for _, tc := range []struct {
		name string
		acq  func(context.Context, store.ClusterLease) (*store.ClusterLease, error)
		want error
	}{
		{"refused", func(context.Context, store.ClusterLease) (*store.ClusterLease, error) { return nil, nil }, ErrUnavailable},
		{"stale", func(_ context.Context, l store.ClusterLease) (*store.ClusterLease, error) {
			l.ExpiresAt = time.Now().Unix() + 10
			return &l, nil
		}, ErrFenced},
		{"late", func(_ context.Context, l store.ClusterLease) (*store.ClusterLease, error) {
			time.Sleep(11 * time.Second)
			return &l, nil
		}, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := testRunner(t, testRepo{acquire: tc.acq})
				hook := func(context.Context, store.ClusterLease) error {
					t.Error("called hook without timely acquisition")
					return nil
				}
				if err := r.Run(t.Context(), testKey, Hooks{Start: hook, Stop: hook}); !errors.Is(err, tc.want) {
					t.Errorf("got %v, want %v", err, tc.want)
				}
				if tc.name == "late" {
					time.Sleep(time.Second)
					synctest.Wait()
				}
			})
		})
	}
}

type wrongTokenRepo struct{ testRepo }

func (r wrongTokenRepo) RenewClusterLease(_ context.Context, l store.ClusterLease, ttl int64, _ *bool) (*store.ClusterLease, error) {
	l.Generation++
	l.ExpiresAt = time.Now().Unix() + ttl
	return &l, nil
}

func TestMismatchedRenewalAndRefusedRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var releases atomic.Int32
		repo := testRepo{release: func(context.Context, store.ClusterLease, *int64) (bool, error) { releases.Add(1); return false, nil }}
		hooks := Hooks{Start: func(context.Context, store.ClusterLease) error { return nil }, Stop: func(context.Context, store.ClusterLease) error { return nil }}
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		if err := testRunner(t, wrongTokenRepo{repo}).Run(ctx, testKey, hooks); !errors.Is(err, ErrLeaseLost) || releases.Load() != 0 {
			t.Fatalf("renewal: %v, releases %d", err, releases.Load())
		}
		hooks.Start = func(context.Context, store.ClusterLease) error { return errors.New("start failed") }
		if err := testRunner(t, repo).Run(ctx, testKey, hooks); !errors.Is(err, ErrLeaseLost) || releases.Load() != 1 {
			t.Fatalf("release: %v, releases %d", err, releases.Load())
		}
	})
}
