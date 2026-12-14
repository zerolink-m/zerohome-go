// Package connections binds opt-in Tuya inventory sync to a global node lease.
package connections

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/runtime"
	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// NewFactory snapshots approved connection ID -> owner ID pairs. Supply the
// RunNode database and a trusted, cancellation-aware transport explicitly.
// Sweeps run serially, immediately and then interval after each completion.
// Individual unavailable connections are retried next sweep, never broadened.
func NewFactory(nodeID string, repo store.ConnectionSync, approved map[int64]int64, interval time.Duration) (runtime.Factory, error) {
	invalid := errors.New("invalid cluster connection sync configuration")
	if strings.TrimSpace(nodeID) == "" || repo.DB == nil || repo.Transport == nil || len(approved) == 0 || interval <= 0 {
		return nil, invalid
	}
	switch v := reflect.ValueOf(repo.Transport); v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.Slice:
		if v.IsNil() {
			return nil, invalid
		}
	}
	approved = maps.Clone(approved)
	ids := slices.Sorted(maps.Keys(approved))
	for _, id := range ids {
		if id <= 0 || approved[id] <= 0 {
			return nil, invalid
		}
	}
	return func(ctx context.Context, lease store.ClusterLease) (func(context.Context) error, error) {
		if ctx == nil || ctx.Done() == nil || lease.Function != "connection_sync" || lease.ResourceID != 0 || lease.OwnerNodeID != nodeID || lease.Generation <= 0 || strings.TrimSpace(lease.Holder) == "" {
			return nil, store.ErrInvalidClusterLease
		}
		if current, ok := worker.CurrentLease(ctx); !ok || current != lease {
			return nil, worker.ErrFenced
		}
		var started atomic.Bool
		return func(work context.Context) error {
			if work == nil || work.Done() != ctx.Done() {
				return store.ErrInvalidClusterLease
			}
			if !started.CompareAndSwap(false, true) {
				return worker.ErrBusy
			}
			confirmed := func() bool {
				current, ok := worker.CurrentLease(ctx)
				current.ExpiresAt = lease.ExpiresAt // A confirmed renewal preserves ownership.
				return ok && current == lease
			}
			for {
				for _, id := range ids {
					if err := ctx.Err(); err != nil {
						return err
					}
					if !confirmed() {
						return worker.ErrFenced
					}
					err := repo.SyncLeasedConnection(ctx, approved[id], id, lease, confirmed)
					if ctx.Err() != nil {
						return ctx.Err()
					}
					if errors.Is(err, store.ErrInvalidClusterLease) || !confirmed() {
						return worker.ErrFenced
					}
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(interval):
				}
			}
		}, nil
	}, nil
}
