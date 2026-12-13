// Package worker manages the lifetime of one local worker per cluster lease.
// Callers select the desired resources and explicitly run their lifecycles.
package worker

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var (
	ErrBusy        = errors.New("cluster worker already running or not confirmed stopped")
	ErrUnavailable = errors.New("cluster lease not acquired")
	ErrLeaseLost   = errors.New("cluster lease ownership lost")
	ErrFenced      = errors.New("cluster worker fenced at lease deadline")
)

// Repository decides lease liveness after locking ownership and returns the
// persisted expiration (Unix seconds) on acquisition and renewal. TTL is in
// seconds; nil denotes refusal. Renew and release fence on the complete token.
type Repository interface {
	TryAcquireClusterLease(context.Context, string, int64, string, string, int64) (*store.ClusterLease, error)
	RenewClusterLease(context.Context, store.ClusterLease, int64, *bool) (*store.ClusterLease, error)
	ReleaseClusterLease(context.Context, store.ClusterLease) (bool, error)
}

var _ Repository = store.ClusterLeaseDBClock{}

type Key struct {
	Function   string
	ResourceID int64
}

type Hooks struct {
	// Start starts local work and returns once startup completes. The context
	// remains live until ownership is lost or shutdown begins; work must honor
	// its cancellation. An error is treated as a potentially partial start.
	Start func(context.Context, store.ClusterLease) error
	// Stop returns nil only when all local work for this start has stopped.
	// It is called after Start returns, even if Start failed. The token passed
	// to both hooks describes the acquisition, not the current expiration.
	Stop func(context.Context, store.ClusterLease) error
}

type leaseKey struct{}

type leaseState struct {
	work   context.Context
	latest atomic.Pointer[confirmedLease]
}

type confirmedLease struct {
	token  store.ClusterLease
	window leaseWindow
}

// CurrentLease returns the last confirmed grant for a Start context or its
// descendants. A snapshot is not a new lease: keep honoring cancellation.
// Neither a pending renewal nor a detached context extends the watchdog.
func CurrentLease(ctx context.Context) (store.ClusterLease, bool) {
	s, ok := ctx.Value(leaseKey{}).(*leaseState)
	if ok {
		g := s.latest.Load()
		if g.window.remaining() > 0 && ctx.Err() == nil && s.work.Err() == nil {
			return g.token, true
		}
	}
	return store.ClusterLease{}, false
}

type Config struct {
	NodeID string
	// Holder defaults to a random token. If supplied, it must be unique to this
	// process. Use a single Runner for a given node and holder.
	Holder string
	// TTL and RenewInterval are whole seconds; TTL must be at least twice
	// RenewInterval. Repository calls have a RenewInterval timeout.
	TTL, RenewInterval time.Duration
	// StopTimeout bounds the combined start cancellation and stop confirmation.
	StopTimeout time.Duration
}

type Runner struct {
	repo Repository
	cfg  Config

	mu   sync.Mutex
	busy map[Key]struct{}
}

func New(repo Repository, cfg Config) (*Runner, error) {
	if repo == nil || cfg.NodeID == "" || cfg.RenewInterval < time.Second || cfg.RenewInterval%time.Second != 0 ||
		cfg.TTL%time.Second != 0 || cfg.TTL/2 < cfg.RenewInterval || cfg.StopTimeout <= 0 {
		return nil, errors.New("invalid cluster worker configuration")
	}
	if cfg.Holder == "" {
		cfg.Holder = rand.Text()
	}
	return &Runner{repo: repo, cfg: cfg, busy: make(map[Key]struct{})}, nil
}

// Run attempts one acquisition and manages that lease until ctx is canceled,
// startup fails, or the lease is lost. It does not retry acquisition. Normal
// shutdown releases the lease only after Stop confirms; ownership loss or a
// missed renewal deadline instead lets the lease expire. If stop cannot be
// confirmed, this Runner refuses to start the same key again.
func (r *Runner) Run(ctx context.Context, key Key, hooks Hooks) error {
	return r.RunWithRelease(ctx, key, hooks, r.repo.ReleaseClusterLease)
}

// RunWithRelease uses a stricter release fence for planned drains. The callback
// must fence on the complete lease token; it runs only after a confirmed stop.
func (r *Runner) RunWithRelease(ctx context.Context, key Key, hooks Hooks, release func(context.Context, store.ClusterLease) (bool, error)) error {
	if release == nil || key.Function == "" || hooks.Start == nil || hooks.Stop == nil {
		return errors.New("invalid cluster worker key or hooks")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	r.mu.Lock()
	if _, ok := r.busy[key]; ok {
		r.mu.Unlock()
		return ErrBusy
	}
	r.busy[key] = struct{}{}
	r.mu.Unlock()

	var db operations
	unconfirmed := false
	defer func() {
		if !unconfirmed {
			// A repository may ignore cancellation. Don't reuse this process's
			// token for the key while an old mutation may still be executing.
			db.whenIdle(func() {
				r.mu.Lock()
				delete(r.busy, key)
				r.mu.Unlock()
			})
		}
	}()

	ttl := int64(r.cfg.TTL / time.Second)
	op, cancel := context.WithTimeout(ctx, r.cfg.RenewInterval)
	acquired := launch(&db, op, func(ctx context.Context) (grant, error) {
		sent := time.Now()
		lease, err := r.repo.TryAcquireClusterLease(ctx, key.Function, key.ResourceID, r.cfg.NodeID, r.cfg.Holder, ttl)
		if lease == nil {
			return grant{}, err
		}
		return grant{lease: *lease, sent: sent}, err
	})
	g, err := await(op, acquired)
	cancel()
	if err != nil {
		return fmt.Errorf("acquire cluster lease: %w", err)
	}
	if g.sent.IsZero() {
		return ErrUnavailable
	}
	lease := g.lease
	if lease.Function != key.Function || lease.ResourceID != key.ResourceID || lease.OwnerNodeID != r.cfg.NodeID || lease.Holder != r.cfg.Holder || lease.Generation <= 0 {
		return errors.New("repository returned a mismatched cluster lease")
	}
	window := r.window(lease.ExpiresAt, g.sent)
	if window.remaining() <= 0 {
		return ErrFenced
	}

	work, fence := context.WithCancel(ctx)
	state := &leaseState{work: work}
	state.latest.Store(&confirmedLease{lease, window})
	started := launch(nil, context.WithValue(work, leaseKey{}, state), func(ctx context.Context) (struct{}, error) {
		if window.remaining() <= 0 {
			return struct{}{}, ErrFenced
		}
		return struct{}{}, hooks.Start(ctx, lease)
	})
	cause, pendingStart := r.maintain(work, &db, state, started)
	fence()

	// Use a fresh deadline even if the caller canceled. Do not invoke Stop
	// while Start could still create work, or release while Stop is pending.
	cleanup := context.WithoutCancel(ctx)
	stopCtx, cancel := context.WithTimeout(cleanup, r.cfg.StopTimeout)
	stopErr := confirmStop(stopCtx, pendingStart, hooks, lease, r.cfg.StopTimeout)
	cancel()
	if stopErr != nil {
		unconfirmed = true
		return errors.Join(cause, fmt.Errorf("confirm cluster worker stop: %w", stopErr))
	}
	if errors.Is(cause, ErrFenced) || errors.Is(cause, ErrLeaseLost) {
		return cause
	}

	releaseCtx, cancel := context.WithTimeout(cleanup, r.cfg.RenewInterval)
	defer cancel()
	released := launch(&db, releaseCtx, func(ctx context.Context) (bool, error) {
		return release(ctx, lease)
	})
	if ok, err := await(releaseCtx, released); err != nil {
		return errors.Join(cause, fmt.Errorf("release cluster lease: %w", err))
	} else if !ok {
		return errors.Join(cause, ErrLeaseLost)
	}
	return cause
}
