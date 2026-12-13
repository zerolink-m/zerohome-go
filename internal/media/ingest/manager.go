package ingest

import (
	"context"
	"errors"
	"sync"
	"time"
)

var (
	ErrManagerClosed  = errors.New("media ingest manager closed")
	ErrSourceLimit    = errors.New("media ingest source limit reached")
	ErrSourceChanging = errors.New("camera source is still shutting down")
	ErrViewerLimit    = errors.New("camera viewer limit reached")
)

// Runner owns one process and must return after cancellation and reaping.
// The manager already reset the hub to the supplied generation.
type Runner func(context.Context, *Hub, uint64, string) error

type Manager struct {
	mu       sync.Mutex
	run      Runner
	capacity int
	idle     time.Duration
	retry    RestartPolicy
	closed   bool
	drained  chan struct{}
	sources  map[int64]*liveSource
}

type liveSource struct {
	url           string
	hub           *Hub
	generation    uint64
	cancel        context.CancelFunc
	cancelRun     context.CancelFunc
	restarting    bool
	viewers, pins int
	done          chan struct{}
	idleTimer     *time.Timer
	idleSequence  uint64
	stopping      bool
}

// NewManager does not start any processes. capacity bounds simultaneous sources,
// including sources still shutting down. idle is the grace after the last viewer.
func NewManager(run Runner, capacity int, idle time.Duration) *Manager {
	if capacity <= 0 {
		capacity = 16
	}
	if idle < 0 {
		idle = 0
	}
	return &Manager{run: run, capacity: capacity, idle: idle, sources: make(map[int64]*liveSource), drained: make(chan struct{})}
}

// Attach shares one process per camera. A source change fences the old process
// and requires a fresh request after it is fully reaped. Viewers never span
// generations. With supervision, Attach during backoff waits for the next run
// via Viewer.Next. Callers must still authorize each attachment separately.
func (m *Manager) Attach(cameraID int64, source string) (*Viewer, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, err := m.sourceLocked(cameraID, source)
	if err != nil {
		return nil, err
	}
	const maxViewersPerSource = 64
	if entry.viewers >= maxViewersPerSource {
		return nil, ErrViewerLimit
	}
	sub, ok := entry.hub.SubscribeGeneration(entry.generation)
	if !ok {
		// A Runner may finish its generation just before returning.
		// Preserve supervised retries only for that expected transition.
		entry.hub.mu.Lock()
		finished := entry.hub.finished && entry.hub.generation == entry.generation+1
		entry.hub.mu.Unlock()
		if m.retry.MaxRetries == 0 || !finished {
			m.stop(entry)
		}
		return nil, ErrSourceChanging
	}
	entry.retain()
	entry.viewers++
	return &Viewer{sub: sub, manager: m, entry: entry}, nil
}

// SourcePin holds demand across generations without subscribing to media.
// A pin does not prevent replacement, terminal failure or Manager.Shutdown.
type SourcePin struct {
	manager *Manager
	entry   *liveSource
	once    sync.Once
}

// Hub is for consumption only. The manager and runner own generation changes.
func (p *SourcePin) Hub() *Hub { return p.entry.hub }

// Done closes after the final runner is reaped and the slot is released.
func (p *SourcePin) Done() <-chan struct{} { return p.entry.done }
func (p *SourcePin) Release()              { p.once.Do(func() { p.manager.detach(p.entry, true) }) }

// Pin shares Attach's source identity, capacity and idle grace. Release when
// the consumer stops; releasing a retired pin never affects a replacement.
func (m *Manager) Pin(cameraID int64, source string) (*SourcePin, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, err := m.sourceLocked(cameraID, source)
	if err != nil {
		return nil, err
	}
	entry.retain()
	entry.pins++
	return &SourcePin{manager: m, entry: entry}, nil
}

func (entry *liveSource) retain() {
	entry.idleSequence++
	if entry.idleTimer != nil {
		entry.idleTimer.Stop()
		entry.idleTimer = nil
	}
}

func (m *Manager) sourceLocked(cameraID int64, source string) (*liveSource, error) {
	if m.closed || m.run == nil {
		return nil, ErrManagerClosed
	}
	if cameraID <= 0 || source == "" {
		return nil, ErrInvalidRTSPSource
	}
	entry := m.sources[cameraID]
	if entry != nil {
		if entry.url != source || entry.stopping {
			m.stop(entry)
			return nil, ErrSourceChanging
		}
		if entry.restarting {
			return nil, ErrSourceChanging
		}
		return entry, nil
	}
	if len(m.sources) >= m.capacity {
		return nil, ErrSourceLimit
	}
	ctx, cancel := context.WithCancel(context.Background())
	hub := New(0, 0)
	gen := hub.Reset(nil)
	entry = &liveSource{url: source, hub: hub, generation: gen, cancel: cancel, done: make(chan struct{})}
	m.sources[cameraID] = entry
	go m.supervise(ctx, cameraID, entry)
	return entry, nil
}

func (m *Manager) stop(entry *liveSource) {
	if entry.stopping {
		return
	}
	entry.stopping = true
	entry.idleSequence++
	if entry.idleTimer != nil {
		entry.idleTimer.Stop()
		entry.idleTimer = nil
	}
	entry.cancel()
}

func (m *Manager) detach(entry *liveSource, pin bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if pin {
		entry.pins--
	} else {
		entry.viewers--
	}
	if entry.viewers != 0 || entry.pins != 0 || entry.stopping {
		return
	}
	if m.idle == 0 {
		m.stop(entry)
		return
	}
	entry.idleSequence++
	seq := entry.idleSequence
	entry.idleTimer = time.AfterFunc(m.idle, func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		if seq == entry.idleSequence && entry.viewers == 0 && entry.pins == 0 {
			m.stop(entry)
		}
	})
}

// Shutdown fences new attachments, cancels all processes, and waits for reap.
func (m *Manager) Shutdown(ctx context.Context) error {
	m.mu.Lock()
	if !m.closed {
		m.closed = true
		for _, entry := range m.sources {
			m.stop(entry)
		}
		if len(m.sources) == 0 {
			close(m.drained)
		}
	}
	m.mu.Unlock()
	select {
	case <-m.drained:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type Viewer struct {
	sub     *Subscription
	manager *Manager
	entry   *liveSource
	once    sync.Once
}

func (v *Viewer) Next(ctx context.Context) ([]byte, error) { return v.sub.Next(ctx) }
func (v *Viewer) Close()                                   { v.once.Do(func() { v.sub.Close(); v.manager.detach(v.entry, false) }) }
