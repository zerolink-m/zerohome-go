package worker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

type grant struct {
	lease store.ClusterLease
	sent  time.Time
}

type leaseWindow struct {
	local time.Time
	wall  time.Time
}

// Fence by the persisted expiration minus one renewal interval. Convert it
// to a monotonic bound so a backward local clock jump cannot extend work.
// Cap that bound from dispatch, so a database clock ahead of the worker or a
// slow response cannot add time to the local watchdog.
func (r *Runner) window(expiresAt int64, sent time.Time) leaseWindow {
	wall := time.Unix(expiresAt, 0).Add(-r.cfg.RenewInterval)
	persisted := sent.Add(wall.Sub(sent))
	return leaseWindow{
		local: minTime(sent.Add(r.cfg.TTL-r.cfg.RenewInterval), persisted),
		wall:  wall,
	}
}

func minTime(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

func (w leaseWindow) remaining() time.Duration {
	now := time.Now()
	return min(w.local.Sub(now), w.wall.Sub(now))
}

// maintain owns all renewal state. The fence timer never waits for a database
// call or a start hook. A single renewal can be in flight; a late result
// cannot revive a fenced local worker or pile up retries.
func (r *Runner) maintain(ctx context.Context, db *operations, state *leaseState, started <-chan result[struct{}]) (error, <-chan result[struct{}]) {
	initial := state.latest.Load()
	lease, window := initial.token, initial.window
	var renewed <-chan result[grant]
	var cancelRenew context.CancelFunc
	var renewDeadline time.Time
	var lastRenewErr error
	defer func() {
		if cancelRenew != nil {
			cancelRenew()
		}
	}()

	next := r.nextRenewal(window)
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		remaining := window.remaining()
		if remaining <= 0 {
			return errors.Join(ErrFenced, lastRenewErr), started
		}
		if err := ctx.Err(); err != nil {
			return err, started
		}
		if renewed == nil && !time.Now().Before(next) {
			next = time.Now().Add(r.cfg.RenewInterval)
			renewDeadline = next
			renewed, cancelRenew = r.renew(ctx, db, lease, renewDeadline)
		}
		// Also recheck wall time periodically, even during a blocked renewal.
		wake := min(remaining, time.Second)
		if renewed == nil {
			wake = min(wake, time.Until(next))
		}
		timer.Reset(wake)
		select {
		case <-ctx.Done():
		case <-timer.C:
		case s := <-started:
			started = nil
			if s.err != nil {
				return fmt.Errorf("start cluster worker: %w", s.err), nil
			}
		case v := <-renewed:
			renewed = nil
			cancelRenew()
			cancelRenew = nil
			// Check the old bound before considering any success, even if the
			// result and the watchdog became ready at the same instant.
			if window.remaining() <= 0 {
				return errors.Join(ErrFenced, lastRenewErr), started
			}
			if errors.Is(v.err, ErrLeaseLost) {
				return ErrLeaseLost, started
			}
			if !time.Now().Before(renewDeadline) {
				lastRenewErr = context.DeadlineExceeded
			} else if v.err != nil {
				lastRenewErr = v.err
			} else {
				expiresAt := v.value.lease.ExpiresAt
				window = r.window(expiresAt, v.value.sent)
				// With Unix-second precision a fast renew can leave expiration
				// unchanged. Don't repeatedly reschedule against the same deadline.
				if expiresAt != lease.ExpiresAt {
					next = r.nextRenewal(window)
				}
				lease.ExpiresAt = expiresAt
				state.latest.Store(&confirmedLease{lease, window})
				lastRenewErr = nil
			}
		}
	}
}

// Unix-second truncation can put a regular renewal at or after the fence
// for a short TTL. In that case try sooner, while a safe window remains.
func (r *Runner) nextRenewal(window leaseWindow) time.Time {
	delay := r.cfg.RenewInterval
	if remaining := window.remaining(); remaining <= delay {
		delay = remaining / 2
	}
	return time.Now().Add(delay)
}

func (r *Runner) renew(ctx context.Context, db *operations, token store.ClusterLease, deadline time.Time) (<-chan result[grant], context.CancelFunc) {
	op, cancel := context.WithDeadline(ctx, deadline)
	return launch(db, op, func(ctx context.Context) (grant, error) {
		sent := time.Now()
		lease, err := r.repo.RenewClusterLease(ctx, token, int64(r.cfg.TTL/time.Second), nil)
		if err != nil {
			return grant{}, err
		}
		if lease == nil || lease.Function != token.Function || lease.ResourceID != token.ResourceID ||
			lease.OwnerNodeID != token.OwnerNodeID || lease.Holder != token.Holder || lease.Generation != token.Generation {
			return grant{}, ErrLeaseLost
		}
		return grant{lease: *lease, sent: sent}, nil
	}), cancel
}

func confirmStop(ctx context.Context, started <-chan result[struct{}], hooks Hooks, lease store.ClusterLease, timeout time.Duration) error {
	// Keep cleanup queued even if a non-cooperative Start outlasts the
	// caller's stop deadline. A late stop attempt cannot trigger release.
	stopped := launch(nil, context.WithoutCancel(ctx), func(cleanup context.Context) (struct{}, error) {
		if started != nil {
			<-started // Even a failed Start may have created work.
		}
		stopCtx := ctx
		if ctx.Err() != nil {
			var cancel context.CancelFunc
			stopCtx, cancel = context.WithTimeout(cleanup, timeout)
			defer cancel()
		}
		return struct{}{}, hooks.Stop(stopCtx, lease)
	})
	_, err := await(ctx, stopped)
	return err
}

// Track calls independently of their caller's deadline. A hung operation
// only holds its own key; it does not hold a lock or delay other lifecycles.
type operations struct {
	mu      sync.Mutex
	pending int
	idle    func()
}

func (o *operations) whenIdle(fn func()) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.pending == 0 {
		fn()
	} else {
		o.idle = fn
	}
}

type result[T any] struct {
	value T
	err   error
}

func launch[T any](ops *operations, ctx context.Context, fn func(context.Context) (T, error)) <-chan result[T] {
	out := make(chan result[T], 1)
	if ops != nil {
		ops.mu.Lock()
		ops.pending++
		ops.mu.Unlock()
	}
	go func() {
		v := result[T]{err: ctx.Err()}
		if v.err == nil {
			v.value, v.err = fn(ctx)
		}
		if ops != nil {
			ops.mu.Lock()
			ops.pending--
			if ops.pending == 0 && ops.idle != nil {
				ops.idle()
			}
			ops.mu.Unlock()
		}
		out <- v
	}()
	return out
}

func await[T any](ctx context.Context, out <-chan result[T]) (T, error) {
	select {
	case v := <-out:
		if err := ctx.Err(); err != nil {
			return v.value, err
		}
		if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
			return v.value, context.DeadlineExceeded
		}
		return v.value, v.err
	case <-ctx.Done():
		var zero T
		return zero, ctx.Err()
	}
}
