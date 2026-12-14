package recorder

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

var (
	ErrBinding = errors.New("recorder: invalid camera or ingest ownership")
	ErrBusy    = errors.New("recorder: previous run not stopped")
)

// CameraWorker records one camera's local hub. Keep one instance per camera;
// the ingest owner supplies the exact hub (hubs have no intrinsic camera ID).
// No source is opened, restarted, or reset by this worker.
type CameraWorker struct {
	root, node, holder string
	cameraID           int64
	hub                *ingest.Hub
	limits             Rotation

	mu             sync.Mutex
	active         *Run
	lastGeneration uint64
	lastLease      store.ClusterLease
	leaseDone      <-chan struct{}
}

// NewCameraWorker binds trusted operator configuration for the worker lifetime.
// root has the same requirements as Record, never a camera-supplied path.
func NewCameraWorker(root string, cameraID int64, node, holder string, hub *ingest.Hub, limits Rotation) (*CameraWorker, error) {
	if cameraID <= 0 || strings.TrimSpace(node) == "" || strings.TrimSpace(holder) == "" || hub == nil {
		return nil, ErrBinding
	}
	if limits.TargetDuration <= 0 || !limits.valid() {
		return nil, ErrInput
	}
	if err := checkDestination(root, cameraID); err != nil {
		return nil, err
	}
	return &CameraWorker{root: root, cameraID: cameraID, node: node, holder: holder, hub: hub, limits: limits}, nil
}

// Run is a single generation's stop handle. A late Stop cannot cancel a successor.
type Run struct {
	worker *CameraWorker
	cancel context.CancelFunc
	done   chan struct{}
	ids    []string
	err    error
}

// Start takes the context and acquisition token from the same ingest lease
// hook. The hook context, not the initial ExpiresAt, tracks subsequent renewals.
// Subscribe synchronously so startup cannot miss the first live sync boundary.
// Stop is required even after a terminal error or MaxClips. Start again only
// with a new hub generation: resubscribing would replay the last GOP.
func (w *CameraWorker) Start(leaseCtx context.Context, lease store.ClusterLease, generation uint64) (*Run, error) {
	return w.StartWithFence(leaseCtx, lease, generation, nil)
}

// PublicationFence must synchronously call link exactly once on acceptance,
// never on rejection. Only the final link, not FFmpeg, runs under the fence.
type PublicationFence func(ctx context.Context, lease store.ClusterLease, link func() error) error

// StartWithFence adds an authoritative per-clip fence to Start's local checks.
func (w *CameraWorker) StartWithFence(leaseCtx context.Context, lease store.ClusterLease, generation uint64, fence PublicationFence) (*Run, error) {
	if leaseCtx == nil || leaseCtx.Done() == nil || lease.Function != "ingest" || lease.ResourceID != w.cameraID ||
		lease.OwnerNodeID != w.node || lease.Holder != w.holder || lease.Generation <= 0 {
		return nil, ErrBinding
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.active != nil {
		return nil, ErrBusy
	}
	if lease.Generation == w.lastLease.Generation {
		if lease != w.lastLease || leaseCtx.Done() != w.leaseDone {
			return nil, ErrBinding
		}
	} else if lease.Generation < w.lastLease.Generation || lease.ExpiresAt <= time.Now().Unix() {
		return nil, ErrBinding
	}
	gen := w.hub.Generation()
	if generation != gen.ID || generation <= w.lastGeneration {
		return nil, ingest.ErrStaleProducer
	}
	sub, err := w.limits.subscribe(leaseCtx, w.root, w.cameraID, w.hub, generation)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(leaseCtx)
	r := &Run{worker: w, cancel: cancel, done: make(chan struct{})}
	w.active, w.lastGeneration = r, generation
	w.lastLease, w.leaseDone = lease, leaseCtx.Done()
	go r.record(ctx, gen, sub, lease, fence)
	return r, nil
}

func (r *Run) record(ctx context.Context, gen ingest.Generation, sub *ingest.Subscription, lease store.ClusterLease, fence PublicationFence) {
	defer close(r.done)
	defer sub.Close()
	// Reset can leave old fragments queued or a remux in flight. Interrupt
	// either promptly, and check synchronously again at the link commit point
	// rather than depending on the watcher having been scheduled.
	watched := make(chan struct{})
	go func() {
		defer close(watched)
		select {
		case <-gen.Ended:
			r.cancel()
		case <-ctx.Done():
		}
	}()
	guard := func() error {
		if err := sub.Err(); err != nil {
			return err
		}
		select {
		case <-gen.Ended:
			return ingest.ErrStaleProducer
		default:
			return ctx.Err()
		}
	}
	w := r.worker
	r.ids, r.err = w.limits.consume(ctx, sub, func(clip []byte) (string, error) {
		if err := guard(); err != nil {
			return "", err
		}
		return recordGuarded(ctx, w.root, w.cameraID, clip, "ffmpeg", runTimeout, func(runCtx context.Context, link func() error) error {
			publish := func() error {
				if err := guard(); err != nil {
					return err
				}
				return link()
			}
			if fence != nil {
				return fence(runCtx, lease, publish)
			}
			return publish()
		})
	})
	r.cancel()
	<-watched
}

// Done closes after subscription cleanup and process reaping.
func (r *Run) Done() <-chan struct{} { return r.done }

// Stop cancels and joins this run. On timeout retry Stop; restart stays blocked.
// Recording errors are separate from stop confirmation (see Result).
func (r *Run) Stop(ctx context.Context) error {
	r.cancel()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-r.done:
	}
	w := r.worker
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.active == r {
		w.active = nil
	}
	return nil
}

// Result waits for completion and returns only committed recording basenames.
func (r *Run) Result() ([]string, error) {
	<-r.done
	return append([]string(nil), r.ids...), r.err
}
