package notify

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

type queueStub struct {
	claim func(context.Context, string, int64, int, int64) ([]store.NotificationClaim, error)
	renew func(context.Context, store.NotificationClaim, int64, int64) (bool, error)
	done  func(context.Context, store.NotificationClaim, int64) (bool, error)
	fail  func(context.Context, store.NotificationClaim, int64, int64, []int64) (bool, error)
}

func (q queueStub) ClaimNotificationJobs(ctx context.Context, node string, now int64, limit int, lease int64) ([]store.NotificationClaim, error) {
	return q.claim(ctx, node, now, limit, lease)
}

func (q queueStub) RenewNotificationClaim(ctx context.Context, claim store.NotificationClaim, now, lease int64) (bool, error) {
	return q.renew(ctx, claim, now, lease)
}

func (q queueStub) CompleteNotificationJob(ctx context.Context, claim store.NotificationClaim, now int64) (bool, error) {
	return q.done(ctx, claim, now)
}

func (q queueStub) FailNotificationJob(ctx context.Context, claim store.NotificationClaim, now, max int64, ids []int64) (bool, error) {
	return q.fail(ctx, claim, now, max, ids)
}

type sourceFunc func(context.Context, store.NotificationClaim) (Job, error)

func (f sourceFunc) Load(ctx context.Context, claim store.NotificationClaim) (Job, error) {
	return f(ctx, claim)
}

type sinkFunc func(context.Context, store.NotificationClaim, Message, int64) (bool, error)

func (f sinkFunc) Deliver(ctx context.Context, claim store.NotificationClaim, msg Message, id int64) (bool, error) {
	return f(ctx, claim, msg, id)
}

func newTestWorker(t *testing.T, q queueStub, source sourceFunc, sink sinkFunc, parallel int) *Worker {
	t.Helper()
	w, err := NewWorker(q, source, sink, "test-node", parallel)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func TestDeliveryRetryPreservesRecipientProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var available = time.Now().Unix()
		var persisted = []int64{2}
		var generation int64
		var completed bool
		var sends []int64
		q := queueStub{
			claim: func(_ context.Context, node string, now int64, limit int, lease int64) ([]store.NotificationClaim, error) {
				if node != "test-node" || limit != 1 || lease != 60 {
					t.Error("wrong claim arguments")
				}
				if now < available || completed {
					return nil, nil
				}
				generation++
				return []store.NotificationClaim{{ID: 8, NodeID: node, Generation: generation}}, nil
			},
			renew: func(_ context.Context, claim store.NotificationClaim, now, lease int64) (bool, error) {
				if claim != (store.NotificationClaim{ID: 8, NodeID: "test-node", Generation: generation}) || now != time.Now().Unix() || lease != 60 {
					t.Error("wrong renewal arguments")
				}
				return true, nil
			},
			fail: func(_ context.Context, claim store.NotificationClaim, now, max int64, ids []int64) (bool, error) {
				if claim.Generation != 1 || max != 5 || !slices.Equal(ids, []int64{3}) {
					t.Error("retry must record only this attempt's successes")
				}
				persisted = append(persisted, ids...)
				available = now + 15
				return true, nil
			},
			done: func(_ context.Context, claim store.NotificationClaim, now int64) (bool, error) {
				if claim.Generation != 2 || now != available {
					t.Error("wrong completion fence or time")
				}
				completed = true
				return true, nil
			},
		}
		w := newTestWorker(t, q, func(context.Context, store.NotificationClaim) (Job, error) {
			return Job{Message: Message{Kind: "motion", Text: "synthetic", Photo: []byte("fixture")}, RecipientIDs: []int64{4, 3, 2, 1, 3}, DeliveredIDs: persisted}, nil
		}, func(_ context.Context, claim store.NotificationClaim, msg Message, id int64) (bool, error) {
			if msg.Text != "synthetic" || string(msg.Photo) != "fixture" {
				t.Error("sink did not receive prepared message")
			}
			sends = append(sends, id)
			if id == 1 && claim.Generation == 1 {
				return false, errors.New("secret provider response")
			}
			return id != 4, nil // Ineligible: never marked delivered.
		}, 1)
		if n, err := w.DeliverBatch(t.Context()); n != 1 || err == nil || err.Error() != ErrDelivery.Error() {
			t.Fatalf("first batch: %d, %v", n, err)
		}
		if n, err := w.DeliverBatch(t.Context()); n != 0 || err != nil {
			t.Fatalf("job should not retry before due: %d, %v", n, err)
		}
		time.Sleep(15 * time.Second)
		if n, err := w.DeliverBatch(t.Context()); n != 1 || err != nil || !completed {
			t.Fatalf("second batch: %d, %v, complete=%v", n, err, completed)
		}
		if want := []int64{1, 3, 4, 1, 4}; !slices.Equal(sends, want) {
			t.Errorf("sends = %v, want %v", sends, want)
		}
	})
}

func TestDeliveryStopsOnLostRight(t *testing.T) {
	for _, tc := range []struct {
		name     string
		initial  bool
		stall    bool
		cancel   bool
		renewErr bool
		stale    bool
		wantErr  error
		elapsed  time.Duration
	}{
		{name: "initial fence", initial: true, wantErr: ErrClaimLost},
		{name: "stale mid-send", stale: true, wantErr: ErrClaimLost, elapsed: 2 * renewInterval},
		{name: "renew error", renewErr: true, wantErr: ErrRenew, elapsed: 2 * renewInterval},
		{name: "renew timeout", stall: true, wantErr: ErrRenew, elapsed: 3 * renewInterval},
		{name: "external cancellation", cancel: true, wantErr: context.Canceled, elapsed: time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(nil)
				claim := store.NotificationClaim{ID: 1, NodeID: "test-node", Generation: 2}
				var claimCalls, renews, loads, retries int
				var sends []int64
				q := queueStub{
					claim: func(context.Context, string, int64, int, int64) ([]store.NotificationClaim, error) {
						claimCalls++
						return []store.NotificationClaim{claim}, nil
					},
					renew: func(ctx context.Context, got store.NotificationClaim, _ int64, _ int64) (bool, error) {
						if got != claim {
							t.Error("renewed wrong claim")
						}
						renews++
						if tc.initial {
							return false, nil
						}
						if renews <= 2 { // One successful heartbeat before failure.
							return true, nil
						}
						if tc.stall {
							<-ctx.Done()
						}
						if tc.renewErr || tc.stall {
							return false, errors.New("secret renewal error")
						}
						return false, nil
					},
					fail: func(ctx context.Context, got store.NotificationClaim, _ int64, max int64, ids []int64) (bool, error) {
						retries++
						if ctx.Err() != nil || got != claim || max != 5 || !slices.Equal(ids, []int64{1}) {
							t.Error("interruption did not preserve confirmed progress with original fence")
						}
						return !tc.stale, nil
					},
				}
				w := newTestWorker(t, q, func(context.Context, store.NotificationClaim) (Job, error) {
					loads++
					return Job{RecipientIDs: []int64{1, 2, 3}}, nil
				}, func(ctx context.Context, _ store.NotificationClaim, _ Message, id int64) (bool, error) {
					sends = append(sends, id)
					if id == 1 {
						return true, nil
					}
					if tc.cancel {
						time.Sleep(time.Second)
						cancel(errors.New("secret caller cause"))
					}
					<-ctx.Done()
					return false, ctx.Err()
				}, 1)
				n, err := w.DeliverBatch(ctx)
				if !errors.Is(err, tc.wantErr) || strings.Contains(err.Error(), "secret") || time.Since(start) != tc.elapsed || claimCalls != 1 {
					t.Fatalf("batch: settled=%d err=%v elapsed=%s claim calls=%d", n, err, time.Since(start), claimCalls)
				}
				if tc.initial {
					if n != 0 || loads != 0 || len(sends) != 0 || retries != 0 {
						t.Error("initial fence failure reached delivery or settlement")
					}
				} else if (n == 0) != tc.stale || loads != 1 || !slices.Equal(sends, []int64{1, 2}) || retries != 1 {
					t.Errorf("settled=%d loads=%d sends=%v retries=%d", n, loads, sends, retries)
				}
			})
		})
	}
}

func TestBatchBoundsConcurrencyAndClaims(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var limits []int
		var claimed int64
		var active, peak atomic.Int32
		started := make(chan struct{}, batchLimit)
		gate := make(chan struct{})
		q := queueStub{
			claim: func(_ context.Context, node string, _ int64, limit int, _ int64) ([]store.NotificationClaim, error) {
				limits = append(limits, limit)
				claims := make([]store.NotificationClaim, limit)
				for i := range claims {
					claimed++
					claims[i] = store.NotificationClaim{ID: claimed, NodeID: node, Generation: 1}
				}
				return claims, nil
			},
			renew: func(context.Context, store.NotificationClaim, int64, int64) (bool, error) { return true, nil },
			done:  func(context.Context, store.NotificationClaim, int64) (bool, error) { return true, nil },
		}
		w := newTestWorker(t, q, func(context.Context, store.NotificationClaim) (Job, error) {
			return Job{RecipientIDs: []int64{1}}, nil
		}, func(context.Context, store.NotificationClaim, Message, int64) (bool, error) {
			n := active.Add(1)
			for old := peak.Load(); n > old && !peak.CompareAndSwap(old, n); old = peak.Load() {
			}
			started <- struct{}{}
			<-gate
			active.Add(-1)
			return true, nil
		}, 3)
		finished := make(chan struct{})
		go func() {
			defer close(finished)
			if n, err := w.DeliverBatch(t.Context()); n != batchLimit || err != nil {
				t.Errorf("batch: %d, %v", n, err)
			}
		}()
		synctest.Wait()
		if len(started) != 3 || !reflect.DeepEqual(limits, []int{3}) {
			t.Error("batch claimed or dispatched beyond immediate capacity")
		}
		if n, err := w.DeliverBatch(t.Context()); n != 0 || !errors.Is(err, ErrBatchRunning) {
			t.Errorf("overlapping batch: %d, %v", n, err)
		}
		close(gate)
		<-finished
		if peak.Load() != 3 || !slices.Equal(limits, []int{3, 3, 3, 3, 3, 3, 2}) {
			t.Errorf("peak=%d limits=%v", peak.Load(), limits)
		}
	})
}

func TestCanceledCompletionCanSaveConfirmedProgress(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	claim := store.NotificationClaim{ID: 8, NodeID: "test-node", Generation: 1}
	q := queueStub{
		claim: func(context.Context, string, int64, int, int64) ([]store.NotificationClaim, error) {
			return []store.NotificationClaim{claim}, nil
		},
		renew: func(context.Context, store.NotificationClaim, int64, int64) (bool, error) { return true, nil },
		done: func(ctx context.Context, got store.NotificationClaim, _ int64) (bool, error) {
			if got != claim {
				t.Error("wrong completion fence")
			}
			cancel()
			return false, ctx.Err()
		},
		fail: func(ctx context.Context, got store.NotificationClaim, _, _ int64, ids []int64) (bool, error) {
			if _, ok := ctx.Deadline(); !ok || ctx.Err() != nil || got != claim || !slices.Equal(ids, []int64{7}) {
				t.Error("recovery must save only confirmed progress with a bounded, fenced write")
			}
			return true, nil
		},
	}
	w := newTestWorker(t, q, func(context.Context, store.NotificationClaim) (Job, error) {
		return Job{RecipientIDs: []int64{7}}, nil
	}, func(context.Context, store.NotificationClaim, Message, int64) (bool, error) {
		return true, nil
	}, 1)
	if n, err := w.DeliverBatch(ctx); n != 1 || !errors.Is(err, context.Canceled) || !errors.Is(err, ErrComplete) {
		t.Fatalf("batch: %d, %v", n, err)
	}
}

func TestRedactedQueueAndLoadFailures(t *testing.T) {
	for _, tc := range []struct {
		name    string
		want    error
		also    error
		settled int
	}{
		{name: "claim", want: ErrClaim},
		{name: "load", want: ErrLoad, settled: 1},
		{name: "retry", want: ErrRetry, also: ErrLoad},
		{name: "complete", want: ErrComplete},
		{name: "stale completion", want: ErrClaimLost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			secret := errors.New("secret job contents")
			claimed := false
			q := queueStub{
				claim: func(context.Context, string, int64, int, int64) ([]store.NotificationClaim, error) {
					if tc.want == ErrClaim {
						return nil, secret
					}
					if claimed {
						return nil, nil
					}
					claimed = true
					return []store.NotificationClaim{{ID: 9, NodeID: "test-node", Generation: 5}}, nil
				},
				renew: func(context.Context, store.NotificationClaim, int64, int64) (bool, error) { return true, nil },
				done: func(context.Context, store.NotificationClaim, int64) (bool, error) {
					if tc.want == ErrClaimLost {
						return false, nil
					}
					return false, secret
				},
				fail: func(_ context.Context, claim store.NotificationClaim, _ int64, max int64, ids []int64) (bool, error) {
					if claim.Generation != max || len(ids) != 0 {
						t.Error("terminal failure should use max attempts, with no fabricated progress")
					}
					if tc.want == ErrRetry {
						return false, secret
					}
					return true, nil
				},
			}
			w := newTestWorker(t, q, func(context.Context, store.NotificationClaim) (Job, error) {
				if tc.want == ErrLoad || tc.also == ErrLoad {
					return Job{}, secret
				}
				return Job{}, nil // No eligible recipients settles without a send.
			}, func(context.Context, store.NotificationClaim, Message, int64) (bool, error) {
				t.Error("unexpected send")
				return false, nil
			}, 1)
			if n, err := w.DeliverBatch(t.Context()); n != tc.settled || !errors.Is(err, tc.want) || tc.also != nil && !errors.Is(err, tc.also) || strings.Contains(err.Error(), "secret") || errors.Is(err, secret) {
				t.Fatalf("batch: %d, %v", n, err)
			}
		})
	}
}
