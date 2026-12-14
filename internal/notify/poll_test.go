package notify

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

func pollSource(context.Context, store.NotificationClaim) (Job, error) {
	return Job{RecipientIDs: []int64{1}}, nil
}

func TestRunDrainsThenWaitsExclusively(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var claims, sends, settled int
		q := queueStub{
			claim: func(_ context.Context, node string, _ int64, limit int, _ int64) ([]store.NotificationClaim, error) {
				claims++
				if limit != 1 || sends != settled {
					t.Error("unexpected wave size or overlapping work")
				}
				if claims > batchLimit+1 {
					return nil, nil
				}
				return []store.NotificationClaim{{NodeID: node}}, nil
			},
			renew: func(context.Context, store.NotificationClaim, int64, int64) (bool, error) { return true, nil },
			done: func(context.Context, store.NotificationClaim, int64) (bool, error) {
				settled++
				return true, nil
			},
		}
		w := newTestWorker(t, q, pollSource, func(context.Context, store.NotificationClaim, Message, int64) (bool, error) {
			sends++
			return true, nil
		}, 1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- w.Run(ctx) }()
		synctest.Wait()
		if w.Run(ctx) != ErrBatchRunning {
			t.Fatal("second poller admitted during idle wait")
		}
		if _, err := w.DeliverBatch(ctx); err != ErrBatchRunning {
			t.Fatal("manual batch admitted during idle wait")
		}
		time.Sleep(1500 * time.Millisecond)
		synctest.Wait()
		cancel()
		if !errors.Is(<-done, context.Canceled) {
			t.Fatal("missing cancellation")
		}
		if settled != batchLimit+1 || sends != settled || claims != settled+2 {
			t.Fatalf("claims=%d sends=%d settled=%d", claims, sends, settled)
		}
		if err := w.Run(ctx); err != context.Canceled || claims != settled+2 {
			t.Fatal("guard not released or polled after cancellation")
		}
	})
}

func TestRunRetryBudgetResetsAndRedacts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var polls []int64
		secret := errors.New("secret database details")
		q := queueStub{claim: func(context.Context, string, int64, int, int64) ([]store.NotificationClaim, error) {
			polls = append(polls, int64(time.Since(start)/time.Second))
			if len(polls) == 3 {
				return nil, nil
			}
			return nil, secret
		}}
		w := newTestWorker(t, q, pollSource, func(context.Context, store.NotificationClaim, Message, int64) (bool, error) { return false, nil }, 1)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		if err := w.Run(ctx); !errors.Is(err, ErrClaim) || errors.Is(err, secret) || strings.Contains(err.Error(), "secret") {
			t.Fatalf("unexpected diagnostic: %v", err)
		}
		if !slices.Equal(polls, []int64{0, 1, 3, 4, 5, 7, 11, 19, 27}) {
			t.Fatalf("poll times: %v", polls)
		}
	})
}

func TestRunStopsOnOwnershipFailure(t *testing.T) {
	for _, want := range []error{ErrRenew, ErrClaimLost} {
		t.Run(want.Error(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var claims int
				q := queueStub{
					claim: func(_ context.Context, node string, _ int64, _ int, _ int64) ([]store.NotificationClaim, error) {
						claims++
						return []store.NotificationClaim{{NodeID: node}}, nil
					},
					renew: func(context.Context, store.NotificationClaim, int64, int64) (bool, error) {
						if want == ErrRenew {
							return false, errors.New("secret")
						}
						return true, nil
					},
					fail: func(context.Context, store.NotificationClaim, int64, int64, []int64) (bool, error) { return false, nil },
				}
				w := newTestWorker(t, q, pollSource, func(context.Context, store.NotificationClaim, Message, int64) (bool, error) {
					return false, errors.New("secret transport details")
				}, 1)
				if err := w.Run(t.Context()); !errors.Is(err, want) || claims != 1 || strings.Contains(err.Error(), "secret") {
					t.Fatalf("claims=%d err=%v", claims, err)
				}
			})
		})
	}
}

func TestRunJoinsCanceledSink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := queueStub{
			claim: func(_ context.Context, node string, _ int64, _ int, _ int64) ([]store.NotificationClaim, error) {
				return []store.NotificationClaim{{NodeID: node}}, nil
			},
			renew: func(context.Context, store.NotificationClaim, int64, int64) (bool, error) { return true, nil },
		}
		entered, release := make(chan struct{}), make(chan struct{})
		w := newTestWorker(t, q, pollSource, func(ctx context.Context, _ store.NotificationClaim, _ Message, _ int64) (bool, error) {
			close(entered)
			<-ctx.Done()
			<-release
			return false, context.Cause(ctx)
		}, 1)
		ctx, cancel := context.WithCancelCause(t.Context())
		done := make(chan error, 1)
		go func() { done <- w.Run(ctx) }()
		<-entered
		cancel(errors.New("secret"))
		synctest.Wait()
		select {
		case <-done:
			t.Error("returned before sink exited")
		default:
		}
		close(release)
		if err := <-done; !errors.Is(err, context.Canceled) || strings.Contains(err.Error(), "secret") {
			t.Fatalf("unexpected cancellation: %v", err)
		}
	})
}
