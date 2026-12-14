package motion

import (
	"context"
	"errors"
	"sync"
	"time"
)

var (
	ErrAlreadyRunning  = errors.New("motion session already running")
	ErrStaleGeneration = errors.New("motion session generation not current")
)

// Manager serializes sessions per camera within one process. Share one Manager
// across owners; the zero value is ready to use. It does not acquire leases.
type Manager struct {
	mu      sync.Mutex
	next    uint64
	cameras map[int64]*cameraRun
}

type cameraRun struct {
	generation uint64
	ctx        context.Context
	cancel     context.CancelFunc
	done       chan struct{}
	err        error
}

// Status is a snapshot of the latest generation. Running includes teardown;
// Stopping means cancellation was requested but Run has not returned yet.
// Done closes after cleanup. Read Status again for the terminal Run error.
type Status struct {
	Generation        uint64
	Running, Stopping bool
	Done              <-chan struct{}
	Err               error
}

func (m *Manager) Status(cameraID int64) (Status, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r := m.cameras[cameraID]
	if r == nil {
		return Status{}, false
	}
	return Status{
		Generation: r.generation, Done: r.done, Err: r.err,
		Running: r.ctx != nil, Stopping: r.ctx != nil && r.ctx.Err() != nil,
	}, true
}

// Start schedules Run under the camera owner's lifetime, not a request context.
// The owner must cancel on lease loss. Success means admitted, not that frames
// are available. Run owns opened sources; the caller owns the detector and must
// keep it available until completion. Shared dependencies must be concurrency-safe.
func (m *Manager) Start(owner context.Context, cameraID int64, cfg Config) (uint64, error) {
	if err := cfg.Validate(cameraID); err != nil {
		return 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := owner.Err(); err != nil {
		return 0, err
	}
	if prev := m.cameras[cameraID]; prev != nil && prev.ctx != nil {
		return 0, ErrAlreadyRunning
	}
	if m.cameras == nil {
		m.cameras = make(map[int64]*cameraRun)
	}
	m.next++
	ctx, cancel := context.WithCancel(owner)
	r := &cameraRun{generation: m.next, ctx: ctx, cancel: cancel, done: make(chan struct{})}
	m.cameras[cameraID] = r
	go func() {
		err := Run(ctx, cameraID, cfg)
		cancel()
		m.mu.Lock()
		// Publish only to this generation, releasing the owner context.
		r.ctx, r.cancel, r.err = nil, nil, err
		close(r.done)
		m.mu.Unlock()
	}()
	return r.generation, nil
}

// Stop cancels only the generation returned by Start and waits for cleanup.
// Concurrent stops join the same run. A timeout (at most five seconds) leaves
// the camera reserved until Run exits; retry Stop to join. Session errors are
// reported by Status, not Stop.
func (m *Manager) Stop(ctx context.Context, cameraID int64, generation uint64) error {
	m.mu.Lock()
	r := m.cameras[cameraID]
	if r == nil || r.generation != generation {
		m.mu.Unlock()
		return ErrStaleGeneration
	}
	cancel := r.cancel
	m.mu.Unlock()
	if cancel == nil {
		return nil
	}
	cancel()
	wait, release := context.WithTimeout(ctx, 5*time.Second)
	defer release()
	select {
	case <-r.done:
		return nil
	case <-wait.Done():
		return wait.Err()
	}
}
