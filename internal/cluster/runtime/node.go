package runtime

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/identity"
	"github.com/zerolink-m/zerohome-go/internal/cluster/schedule"
	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// NodeConfig is an explicit, effective local policy, not raw app settings.
// NodeID must match the existing identity or is provisioned at IdentityPath.
// HeartbeatInterval, TTL and RenewInterval are whole seconds. StopTimeout
// must fit within the watchdog margin (RenewInterval), and WriteTimeout
// must not exceed the heartbeat interval.
type NodeConfig struct {
	IdentityPath, NodeID               string
	Advertisement                      store.ClusterNodeAdvertisement
	HeartbeatInterval, WriteTimeout    time.Duration
	ReconcileInterval, SnapshotTimeout time.Duration
	TTL, RenewInterval, StopTimeout    time.Duration
	IngestCheck                        store.IngestCheck // optional additional publication authorization
}

// Factory constructs one blocking task after acquisition, never before. It
// must not start work itself. The task must honor cancellation and join all
// its work before returning nil or ctx.Err(). Other errors fail the node and
// prevent early release. Factories may run concurrently for different keys.
type Factory func(context.Context, store.ClusterLease) (func(context.Context) error, error)

type ingestFenceKey struct{}

type ingestFence = func(context.Context, store.ClusterLease, func() error) error

// IngestFence returns the final-publication check installed by RunNode.
// Direct TaskHooks users without a node retain their local-only guard.
func IngestFence(ctx context.Context) ingestFence {
	fence, _ := ctx.Value(ingestFenceKey{}).(ingestFence)
	return fence
}

// RunNode explicitly runs one node on a caller-owned MySQL pool with the
// migrated cluster schema. The caller must exclusively own the trusted identity
// directory and node ID for the run. Registration is not a process lock.
// Camera functions always use authoritative SQL selectors and handoffs.
// Construct a fresh run only after all previous work is known stopped.
func RunNode(parent context.Context, db *sql.DB, cfg NodeConfig, factories map[string]Factory) error {
	if err := parent.Err(); err != nil {
		return err
	}
	if db == nil || !identity.ValidPath(cfg.IdentityPath) || cfg.Advertisement.Validate(cfg.NodeID) != nil ||
		cfg.HeartbeatInterval < time.Second || cfg.HeartbeatInterval%time.Second != 0 ||
		cfg.WriteTimeout <= 0 || cfg.WriteTimeout > cfg.HeartbeatInterval ||
		cfg.StopTimeout > cfg.RenewInterval || len(factories) == 0 {
		return errors.New("invalid cluster node configuration")
	}
	ad := cfg.Advertisement
	ad.Capabilities = maps.Clone(ad.Capabilities)
	ctx, stop := context.WithCancelCause(parent)
	defer stop(nil)
	builders := make(map[string]func() worker.Hooks, len(factories))
	for name, factory := range factories {
		if !schedule.Supported(name) || !ad.Capabilities[name] || factory == nil {
			return fmt.Errorf("invalid cluster factory for %q", name)
		}
		builders[name] = func() worker.Hooks { return TaskHooks(factory, stop) }
	}
	for name, enabled := range ad.Capabilities {
		if !schedule.Supported(name) || enabled && builders[name] == nil {
			return fmt.Errorf("unsupported cluster capability or missing factory for %q", name)
		}
	}
	s := store.Store{DB: db}
	snapshot := func(ctx context.Context) (Snapshot, error) {
		ids, err := s.ClusterCameraIDs(ctx, ad.Capabilities)
		return Snapshot{Enabled: ad.Capabilities, CameraIDs: ids}, err
	}
	var runtimeErr error // OnError is serialized by Runtime.Run.
	rt, err := newWithHooks(store.ClusterNodeLeases{ClusterLeaseDBClock: store.ClusterLeaseDBClock{Store: s}}, Config{
		Worker:   worker.Config{NodeID: cfg.NodeID, TTL: cfg.TTL, RenewInterval: cfg.RenewInterval, StopTimeout: cfg.StopTimeout},
		Interval: cfg.ReconcileInterval, SnapshotTimeout: cfg.SnapshotTimeout, HandoffHeartbeatInterval: cfg.HeartbeatInterval,
		OnError: func(err error) {
			if canceledBy(ctx, err) {
				return
			}
			runtimeErr = errors.Join(runtimeErr, err)
			stop(err)
		},
	}, snapshot, builders)
	if err != nil {
		return err
	}
	rt.fail = stop
	local, err := identity.Provision(cfg.IdentityPath, cfg.NodeID)
	if err != nil {
		return fmt.Errorf("provision cluster identity: %w", err)
	}
	if local.NodeID != cfg.NodeID {
		return store.ErrClusterNodeIdentity
	}
	started := time.Now().Unix()
	op, cancel := context.WithTimeout(ctx, cfg.WriteTimeout)
	err = s.RegisterClusterNode(op, local, ad, started)
	err = finishWrite(op, cancel, err)
	if err != nil {
		return fmt.Errorf("register cluster node: %w", err)
	}
	if err := identity.MarkRegistered(cfg.IdentityPath, local); err != nil {
		return fmt.Errorf("mark cluster identity registered: %w", err)
	}
	local.Pending = false
	done := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(cfg.HeartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				done <- nil
				return
			case <-ticker.C:
				op, cancel := context.WithTimeout(ctx, cfg.WriteTimeout)
				err := s.HeartbeatClusterNode(op, local, ad, started, time.Now().Unix())
				err = finishWrite(op, cancel, err)
				if err != nil && !canceledBy(ctx, err) {
					err = fmt.Errorf("heartbeat cluster node: %w", err)
					stop(err)
					done <- err
					return
				}
			}
		}
	}()
	var fence ingestFence = func(ctx context.Context, lease store.ClusterLease, link func() error) error {
		return s.PublishIngestChecked(ctx, lease, cfg.IngestCheck, link)
	}
	err = rt.Run(context.WithValue(ctx, ingestFenceKey{}, fence))
	stop(err)
	heartbeatErr := <-done
	if !canceledBy(ctx, err) {
		runtimeErr = errors.Join(runtimeErr, err)
	}
	if heartbeatErr != nil || runtimeErr != nil {
		return errors.Join(heartbeatErr, runtimeErr)
	}
	return context.Cause(ctx)
}

// A commit can return after the deadline, even when the driver reports success.
func finishWrite(ctx context.Context, cancel context.CancelFunc, err error) error {
	defer cancel()
	if err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return ctx.Err()
}

// Don't hide cleanup failures joined with a cancellation.
func canceledBy(ctx context.Context, err error) bool {
	for err != nil {
		if err == ctx.Err() {
			return true
		}
		err = errors.Unwrap(err)
	}
	return false
}

// TaskHooks adapts a Factory for one worker run, as used by RunNode. Pass
// the supervisor's cancel function to fence the run on unexpected task exit.
// Construct fresh hooks per acquisition; factory and stop must be non-nil.
func TaskHooks(factory Factory, stop context.CancelCauseFunc) worker.Hooks {
	var done chan error // Stop runs only after Start returns.
	return worker.Hooks{
		Start: func(ctx context.Context, l store.ClusterLease) error {
			run, err := factory(ctx, l)
			if err != nil {
				return err
			}
			if run == nil {
				return errors.New("cluster factory returned nil task")
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			done = make(chan error, 1)
			go func() {
				if ctx.Err() != nil {
					done <- nil
					return
				}
				err := run(ctx)
				if ctx.Err() == nil {
					if err == nil {
						err = errors.New("unexpected task exit")
					}
					err = fmt.Errorf("cluster task %s/%d: %w", l.Function, l.ResourceID, err)
					stop(err)
				} else if canceledBy(ctx, err) {
					err = nil
				}
				done <- err
			}()
			return nil
		},
		Stop: func(ctx context.Context, _ store.ClusterLease) error {
			if done == nil {
				return nil
			}
			select {
			case err := <-done:
				return err
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}
}
