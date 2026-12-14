// Package motion binds local motion sessions to cluster worker leases.
package motion

import (
	"context"
	"errors"
	"maps"
	"strings"
	"sync/atomic"

	"github.com/zerolink-m/zerohome-go/internal/cluster/runtime"
	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	session "github.com/zerolink-m/zerohome-go/internal/motion"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// NewFactory builds an opt-in RunNode "motion" factory. The caller supplies
// the trusted camera-to-source mapping, owns the detectors and shares one
// Manager across owners. Dependencies must honor cancellation and finish
// cleanup within the node's stop budget. No sources are opened at construction.
func NewFactory(nodeID string, manager *session.Manager, cameras map[int64]session.Config) (runtime.Factory, error) {
	if strings.TrimSpace(nodeID) == "" || manager == nil || len(cameras) == 0 {
		return nil, errors.New("invalid cluster motion configuration")
	}
	cameras = maps.Clone(cameras)
	for id, cfg := range cameras {
		if err := cfg.Validate(id); err != nil {
			return nil, err
		}
	}
	return func(ctx context.Context, lease store.ClusterLease) (func(context.Context) error, error) {
		cfg, ok := cameras[lease.ResourceID]
		if !ok || lease.Function != "motion" || lease.OwnerNodeID != nodeID || lease.Generation <= 0 ||
			strings.TrimSpace(lease.Holder) == "" || ctx == nil || ctx.Done() == nil {
			return nil, store.ErrInvalidClusterLease
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if current, ok := worker.CurrentLease(ctx); !ok || current != lease {
			return nil, worker.ErrFenced
		}
		var started atomic.Bool
		return func(work context.Context) error {
			if work == nil || work.Done() != ctx.Done() {
				return store.ErrInvalidClusterLease
			}
			if err := checkGrant(work, lease); err != nil {
				return err
			}
			if !started.CompareAndSwap(false, true) {
				return session.ErrAlreadyRunning
			}
			id := lease.ResourceID
			generation, err := manager.Start(ctx, id, cfg)
			if err != nil {
				return err
			}
			// The worker cancels the owner before TaskHooks.Stop. Join even
			// during cancellation: Done closes only after source cleanup.
			status, ok := manager.Status(id)
			if !ok || status.Generation != generation {
				return session.ErrStaleGeneration
			}
			<-status.Done
			status, ok = manager.Status(id)
			if !ok || status.Generation != generation {
				return session.ErrStaleGeneration
			}
			return status.Err
		}, nil
	}, nil
}

func checkGrant(ctx context.Context, lease store.ClusterLease) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	current, ok := worker.CurrentLease(ctx)
	lease.ExpiresAt = current.ExpiresAt // renewals change only the expiration
	if !ok || lease != current {
		return worker.ErrFenced
	}
	return nil
}
