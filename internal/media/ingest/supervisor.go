package ingest

import (
	"context"
	"errors"
	"time"
)

// RestartPolicy bounds retries after premature clean exits, process failures
// and watchdog timeouts. A run lasting Stable with a complete fragment resets
// the budget. Validation, framing and ownership errors are terminal.
type RestartPolicy struct {
	Initial, Max, Stable time.Duration
	MaxRetries           int
}

// NewSupervisedManager opts into demand-driven retries. Like NewManager it
// starts nothing until Attach. Closing the last viewer cancels even a pending
// retry after idle; choose idle to allow time for authorized reconnects.
func NewSupervisedManager(run Runner, capacity int, idle time.Duration, p RestartPolicy) (*Manager, error) {
	if p.Initial <= 0 || p.Max < p.Initial || p.Stable <= 0 || p.MaxRetries <= 0 {
		return nil, errors.New("invalid ingest restart policy")
	}
	m := NewManager(run, capacity, idle)
	m.retry = p
	return m, nil
}

func retryable(err error) bool {
	return err == nil || errors.Is(err, ErrProcessStart) || errors.Is(err, ErrProcessExit) ||
		errors.Is(err, ErrProcessOutput) || errors.Is(err, ErrProcessFirstOutput) || errors.Is(err, ErrProcessStalled)
}

// Restart requests replacement of this viewer's active supervised run. It
// cannot interrupt a later generation, a pending retry or a single-run manager.
func (v *Viewer) Restart() bool {
	m, e := v.manager, v.entry
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.retry.MaxRetries == 0 || e.stopping || e.cancelRun == nil {
		return false
	}
	e.hub.mu.Lock()
	defer e.hub.mu.Unlock()
	if v.sub.closed != nil {
		return false
	}
	e.restarting = true
	e.cancelRun()
	e.cancelRun = nil
	return true
}

// One goroutine owns a source slot from reservation through final reap.
// Never run a replacement in parallel with a canceled or retiring Runner.
func (m *Manager) supervise(ctx context.Context, id int64, e *liveSource) {
	p := m.retry
	delay, retries := p.Initial, 0
	m.mu.Lock()
	for !e.stopping {
		gen := e.generation
		// A prior runner may have lost ownership during backoff.
		e.hub.mu.Lock()
		current := e.hub.generation == gen && e.hub.producer == 0
		e.hub.mu.Unlock()
		if !current {
			break
		}
		runCtx, cancel := context.WithCancel(ctx)
		e.cancelRun = cancel
		m.mu.Unlock()
		started := time.Now()
		err := m.run(runCtx, e.hub, gen, e.url)
		cancel()
		m.mu.Lock()
		e.cancelRun = nil
		e.hub.finishGeneration(gen, err)
		requested := e.restarting && (err == nil || errors.Is(err, context.Canceled))
		e.restarting = false
		if e.stopping || p.MaxRetries == 0 || (!requested && !retryable(err)) {
			break
		}
		published, ok := e.hub.claimNext(gen)
		if !ok {
			break
		}
		if published && time.Since(started) >= p.Stable {
			delay, retries = p.Initial, 0
		}
		pause := p.Initial
		if !requested {
			if retries >= p.MaxRetries {
				break
			}
			retries++
			pause = delay
			delay += min(delay, p.Max-delay)
		}
		e.generation++
		m.mu.Unlock()
		timer := time.NewTimer(pause)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
		}
		m.mu.Lock()
	}
	if e.stopping {
		// Cancellation may have interrupted backoff with viewers waiting.
		e.hub.finishGeneration(e.generation, ctx.Err())
	}
	m.stop(e)
	delete(m.sources, id)
	close(e.done)
	if m.closed && len(m.sources) == 0 {
		close(m.drained)
	}
	m.mu.Unlock()
}
