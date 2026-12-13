package runtime

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/schedule"
	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type handoffStore interface {
	worker.Repository
	ReserveCameraHandoff(context.Context, string, []int64, string, int64, int64, int64) (*store.CameraHandoff, error)
	OutgoingCameraHandoffs(context.Context, string, string) ([]store.CameraHandoff, error)
	CheckCameraDrain(context.Context, store.CameraHandoff, int64) (bool, error)
	ReleaseCameraHandoff(context.Context, store.CameraHandoff, int64) (bool, error)
	TryAcquireCameraLease(context.Context, string, int64, string, string, int64, int64) (*store.ClusterLease, error)
}

var _ handoffStore = store.ClusterLeaseDBClock{}

type handoffRepo struct {
	handoffStore
	heartbeat int64
}

func isCamera(function string) bool { return function == "ingest" || function == "motion" }

func (r *handoffRepo) TryAcquireClusterLease(ctx context.Context, function string, id int64, node, holder string, ttl int64) (*store.ClusterLease, error) {
	if isCamera(function) {
		return r.TryAcquireCameraLease(ctx, function, id, node, holder, ttl, r.heartbeat)
	}
	return r.handoffStore.TryAcquireClusterLease(ctx, function, id, node, holder, ttl)
}

// Both tokens belong to one invocation, never to the reusable resource key.
type cameraJob struct {
	started atomic.Pointer[store.ClusterLease]
	drain   atomic.Pointer[store.CameraHandoff]
}

func (r *Runtime) runCamera(ctx context.Context, key worker.Key, hooks worker.Hooks, j *job) error {
	start := hooks.Start
	hooks.Start = func(ctx context.Context, lease store.ClusterLease) error {
		if err := start(ctx, lease); err != nil {
			return err
		}
		j.started.Store(&lease)
		return nil
	}
	return r.runner.RunWithRelease(ctx, key, hooks, func(ctx context.Context, lease store.ClusterLease) (bool, error) {
		h := j.drain.Load()
		if h == nil {
			return r.handoffs.ReleaseClusterLease(ctx, lease)
		}
		ok, err := r.handoffs.ReleaseCameraHandoff(ctx, *h, r.handoffs.heartbeat)
		if !ok && err == nil {
			err = errors.New("camera handoff invalidated during stop")
		}
		return ok, err
	})
}

func (r *Runtime) reconcileHandoffs(ctx context.Context, sel schedule.Selection, jobs map[worker.Key]*job) error {
	op, cancel := context.WithTimeout(ctx, r.cfg.SnapshotTimeout)
	defer cancel()
	db, cfg := r.handoffs, r.cfg.Worker
	outgoing, err := db.OutgoingCameraHandoffs(op, sel.Function, cfg.NodeID)
	if err != nil {
		return err
	}
	for _, h := range outgoing {
		id := h.Source.ResourceID
		j := jobs[worker.Key{Function: sel.Function, ResourceID: id}]
		if _, wanted := slices.BinarySearch(sel.Wanted, id); !wanted || j == nil || j.drain.Load() != nil {
			continue
		}
		lease := j.started.Load()
		// Expiration can change on renewal; the rest of the token cannot.
		if lease == nil || h.Source.Function != lease.Function || h.Source.OwnerNodeID != lease.OwnerNodeID ||
			h.Source.Generation != lease.Generation || h.Source.Holder != lease.Holder || h.ReceiverNodeID == "" || h.ReceiverNodeID == cfg.NodeID {
			continue
		}
		ok, err := db.CheckCameraDrain(op, h, db.heartbeat)
		if err != nil {
			return err
		}
		deadline, _ := op.Deadline()
		if op.Err() != nil || !time.Now().Before(deadline) {
			return context.DeadlineExceeded
		}
		if ok {
			j.drain.Store(&h)
			j.cancel()
			return nil // At most one voluntary drain per function per pass.
		}
	}
	if len(sel.Missing) == 0 {
		return nil
	}
	// Never start from a reservation. Missing work still goes through the
	// runner's exclusive acquisition, even on the requesting node.
	_, err = db.ReserveCameraHandoff(op, sel.Function, sel.Wanted, cfg.NodeID,
		int64(cfg.TTL/time.Second), int64(cfg.RenewInterval/time.Second), db.heartbeat)
	return err
}
