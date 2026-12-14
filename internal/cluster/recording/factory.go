// Package recording adapts local ingest hubs to lease-scoped recording tasks.
package recording

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/runtime"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/recorder"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// NewFactory returns an opt-in entry for RunNode's "ingest" key recording
// exactly the supplied cameras. Use one factory per node run, with a
// stopTimeout shorter than NodeConfig.StopTimeout. The caller owns the
// trusted recording root and authorized camera-to-hub mapping and must supply
// a fresh, already reset generation for each acquisition. This consumer never
// opens a source or resets a hub. A generation end or MaxClips ends the task;
// RunNode treats early completion as a failure, not a retry.
func NewFactory(nodeID, root string, hubs map[int64]*ingest.Hub, limits recorder.Rotation, stopTimeout time.Duration) (runtime.Factory, error) {
	enabled := make(map[int64]bool, len(hubs))
	for id := range hubs {
		enabled[id] = true
	}
	return factory(nil, nodeID, root, hubs, enabled, limits, stopTimeout)
}

// Consumer must not reset the hub and must join all work on cancellation
// within the node stop budget, as required by runtime.Factory.
type Consumer func(context.Context, store.ClusterLease, *ingest.Hub) error

// WithRecording composes the single "ingest" factory allowed by RunNode.
// As in NewFactory, hubs is the trusted mapping for the lifetime of the run.
// Primary (e.g. a relay's Run method) receives every camera; only explicitly
// enabled cameras are also recorded. Both receive the same lease, context
// and hub. Either consumer exiting stops both.
func WithRecording(primary Consumer, nodeID, root string, hubs map[int64]*ingest.Hub, enabled map[int64]bool, limits recorder.Rotation, stopTimeout time.Duration) (runtime.Factory, error) {
	if primary == nil {
		return nil, recorder.ErrBinding
	}
	return WithRecordingFactory(func(context.Context, store.ClusterLease, *ingest.Hub, uint64) (Consumer, error) {
		return primary, nil
	}, nodeID, root, hubs, enabled, limits, stopTimeout)
}

// PrimaryFactory builds a consumer for the generation captured at acquisition.
// Calls are serialized with consumer execution per camera, but may overlap for
// different cameras. Do not start work here: recorder admission can still fail.
type PrimaryFactory func(context.Context, store.ClusterLease, *ingest.Hub, uint64) (Consumer, error)

// WithRecordingFactory is WithRecording for acquisition-scoped consumers.
// The holder, per-camera exclusion and recorder workers persist across builds.
func WithRecordingFactory(build PrimaryFactory, nodeID, root string, hubs map[int64]*ingest.Hub, enabled map[int64]bool, limits recorder.Rotation, stopTimeout time.Duration) (runtime.Factory, error) {
	if build == nil {
		return nil, recorder.ErrBinding
	}
	return factory(func(ctx context.Context, l store.ClusterLease, h *ingest.Hub, gen uint64) (Consumer, uint64, error) {
		if gen == 0 {
			return nil, 0, ingest.ErrStaleProducer
		}
		primary, err := build(ctx, l, h, gen)
		return primary, gen, err
	}, nodeID, root, hubs, enabled, limits, stopTimeout)
}

// GenerationFactory runs under the per-camera guard, after validating the
// acquisition snapshot. It may reserve a fresh generation on an exclusively
// owned hub. Return that exact ID; start producers only inside the consumer,
// after synchronous recorder subscription (if enabled).
type GenerationFactory func(context.Context, store.ClusterLease, *ingest.Hub, uint64) (Consumer, uint64, error)

// WithGenerationFactory is WithRecordingFactory for tasks owning their source.
func WithGenerationFactory(build GenerationFactory, nodeID, root string, hubs map[int64]*ingest.Hub, enabled map[int64]bool, limits recorder.Rotation, stopTimeout time.Duration) (runtime.Factory, error) {
	if build == nil {
		return nil, recorder.ErrBinding
	}
	return factory(build, nodeID, root, hubs, enabled, limits, stopTimeout)
}

type camera struct {
	hub    *ingest.Hub
	record bool
	busy   atomic.Bool
	worker *recorder.CameraWorker // accessed only while busy
}

func factory(build GenerationFactory, nodeID, root string, hubs map[int64]*ingest.Hub, enabled map[int64]bool, limits recorder.Rotation, stopTimeout time.Duration) (runtime.Factory, error) {
	if strings.TrimSpace(nodeID) == "" || len(hubs) == 0 || stopTimeout <= 0 {
		return nil, recorder.ErrBinding
	}
	cameras := make(map[int64]*camera, len(hubs))
	seen := make(map[*ingest.Hub]bool, len(hubs))
	for id, hub := range hubs {
		if id <= 0 || hub == nil || seen[hub] {
			return nil, recorder.ErrBinding
		}
		seen[hub] = true
		cameras[id] = &camera{hub: hub, record: enabled[id]}
	}
	for id, record := range enabled {
		if record && cameras[id] == nil {
			return nil, recorder.ErrBinding
		}
	}

	// RunNode's runner generates one holder for all keys. Pin it from the
	// first acquisition; never replace a worker to bypass its restart fence.
	var once sync.Once
	var holder string
	return func(ctx context.Context, lease store.ClusterLease) (func(context.Context) error, error) {
		c := cameras[lease.ResourceID]
		if c == nil || lease.Function != "ingest" || lease.OwnerNodeID != nodeID || strings.TrimSpace(lease.Holder) == "" ||
			lease.Generation <= 0 || lease.ExpiresAt <= time.Now().Unix() || ctx == nil || ctx.Done() == nil {
			return nil, recorder.ErrBinding
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		once.Do(func() { holder = lease.Holder })
		if holder != lease.Holder {
			return nil, recorder.ErrBinding
		}
		snapshot := c.hub.Generation().ID
		return func(work context.Context) error {
			if work == nil || work.Done() != ctx.Done() || lease.ExpiresAt <= time.Now().Unix() {
				return recorder.ErrBinding
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if !c.busy.CompareAndSwap(false, true) {
				return recorder.ErrBusy
			}
			defer c.busy.Store(false)
			generation := snapshot
			if generation != c.hub.Generation().ID {
				return ingest.ErrStaleProducer
			}
			var primary Consumer
			if build != nil {
				var err error
				primary, generation, err = build(ctx, lease, c.hub, generation)
				if err != nil {
					return err
				}
				if primary == nil {
					return recorder.ErrBinding
				}
			}
			if generation == 0 || generation != c.hub.Generation().ID {
				return ingest.ErrStaleProducer
			}
			if !c.record {
				return primary(ctx, lease, c.hub)
			}
			if c.worker == nil {
				w, err := recorder.NewCameraWorker(root, lease.ResourceID, nodeID, holder, c.hub, limits)
				if err != nil {
					return err
				}
				c.worker = w
			}
			shared, cancel := context.WithCancel(ctx)
			defer cancel()
			run, err := c.worker.StartWithFence(shared, lease, generation, runtime.IngestFence(ctx))
			if err != nil {
				return err
			}
			if primary == nil {
				return wait(shared, run, stopTimeout)
			}
			return join(shared, cancel, run, stopTimeout, func() error {
				return primary(shared, lease, c.hub)
			})
		}, nil
	}, nil
}

func join(ctx context.Context, cancel context.CancelFunc, run *recorder.Run, timeout time.Duration, primary func() error) error {
	done := make(chan error, 1)
	go func() {
		err := primary()
		cancel()
		done <- err
	}()
	recordErr := wait(ctx, run, timeout)
	cancel()
	primaryErr := <-done
	// Only suppress plain cancellation, not joined cleanup failures.
	if primaryErr == ctx.Err() {
		primaryErr = nil
	}
	if recordErr == ctx.Err() {
		recordErr = nil
	}
	return errors.Join(primaryErr, recordErr)
}

type recordingRun interface {
	Done() <-chan struct{}
	Stop(context.Context) error
	Result() ([]string, error)
}

func wait(ctx context.Context, run recordingRun, timeout time.Duration) error {
	select {
	case <-ctx.Done():
	case <-run.Done():
	}
	stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	if err := run.Stop(stop); err != nil {
		// Result blocks until reaping. Leave the worker fenced and keep the
		// cleanup failure distinct from cancellation of the lease context.
		return errors.Join(errors.New("recording stop unconfirmed"), err)
	}
	_, err := run.Result()
	return err
}
