package hls

import (
	"context"
	"errors"
	"os"
	"sync"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
)

// Supervisor owns successive scratch runs on one caller-owned hub. It never
// starts a source. The timeline is reserved for its use until Done closes.
type Supervisor struct {
	cancel context.CancelFunc
	done   chan struct{}
	err    error // published by closing done

	mu      sync.Mutex
	current *Process
	changed chan struct{}
}

// StartSupervisor starts the first child synchronously. With follow disabled
// any loss is terminal (single-generation staging). Otherwise, after a reset
// wait for the latest generation's init rather than spawning on an empty hub.
func StartSupervisor(parent context.Context, t *Timeline, hub *ingest.Hub, opts ProcessOptions, follow bool) (*Supervisor, error) {
	ctx, cancel := context.WithCancel(parent)
	p, err := StartProcess(ctx, t, hub, opts)
	if err != nil {
		cancel()
		return nil, err
	}
	s := &Supervisor{cancel: cancel, done: make(chan struct{}), current: p, changed: make(chan struct{})}
	go func() {
		defer close(s.done)
		defer cancel()
		s.err = p.Wait()
		if follow {
			s.err = s.restart(ctx, t, hub, opts, p.source, s.err)
		}
	}()
	return s, nil
}

func (s *Supervisor) restart(ctx context.Context, t *Timeline, hub *ingest.Hub, opts ProcessOptions, source ingest.Generation, last error) error {
	// Never reset this budget on readiness: a child can publish then crash
	// repeatedly. Even rapid source replacements incur the minimum delay.
	const retries = 3
	attempt := 0
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(last, ErrSequenceExhausted) || errors.Is(last, ErrActive) {
			return last
		}
		latest := hub.Generation()
		if latest.ID != source.ID {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-latest.Ended:
				continue
			case <-latest.Initialized:
			}
			source, attempt = latest, 0
		} else {
			if attempt == retries {
				return last
			}
			attempt++
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond << max(0, attempt-1)):
		}
		select {
		case <-source.Ended:
			continue
		default:
		}
		p, err := startGeneration(ctx, t, hub, source, opts)
		if err != nil {
			last = err
			continue
		}
		s.mu.Lock()
		s.current = p
		close(s.changed)
		s.changed = make(chan struct{})
		s.mu.Unlock()
		last = p.Wait() // includes feeder shutdown, child reap and scratch cleanup
	}
}

func (s *Supervisor) snapshot() (*Process, <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.current, s.changed
}

// WaitReady follows replacements without accepting a previous run's readiness.
func (s *Supervisor) WaitReady(ctx context.Context) error {
	for {
		p, changed := s.snapshot()
		if err := p.WaitReady(ctx); err == nil && p.live() {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.done:
			return s.err
		case <-changed:
		}
	}
}

func (s *Supervisor) Playlist() string {
	p, _ := s.snapshot()
	return p.Playlist()
}

func (s *Supervisor) OpenSegment(name string) (*os.File, error) {
	p, _ := s.snapshot()
	return p.OpenSegment(name)
}

func (s *Supervisor) Done() <-chan struct{} { return s.done }
func (s *Supervisor) Wait() error           { <-s.done; return s.err }
func (s *Supervisor) Stop() error           { s.cancel(); return s.Wait() }
