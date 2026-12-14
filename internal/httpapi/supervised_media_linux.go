package httpapi

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"

	"github.com/zerolink-m/zerohome-go/internal/media/stagingpipe"
	"github.com/zerolink-m/zerohome-go/internal/media/workersupervisor"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// SupervisedMediaBinding pairs an authorized source with its trusted Pin and
// isolated Launcher. Pin's optional Accept must be a synchronous read-only
// observer. Release still owns external cleanup.
type SupervisedMediaBinding struct {
	CameraID   int64
	Source     store.CameraStreamSource
	Supervisor workersupervisor.Supervisor
}

// NewWithAccountsAndSupervisedMediaWorker is the single-camera adapter.
func NewWithAccountsAndSupervisedMediaWorker(version string, repo SessionRepository, config AuthConfig, media MediaConfig, id int64, src store.CameraStreamSource, supervisor workersupervisor.Supervisor) (http.Handler, func(context.Context) error, error) {
	return NewWithAccountsAndSupervisedMediaWorkers(version, repo, config, media, []SupervisedMediaBinding{{CameraID: id, Source: src, Supervisor: supervisor}})
}

// NewWithAccountsAndSupervisedMediaWorkers builds one persistent HTTP handler
// and a single-use blocking run function. Requests never start workers. A
// terminal failure takes only that camera offline. Cancel run's context at
// shutdown and wait for run to join all supervisors and report their errors.
func NewWithAccountsAndSupervisedMediaWorkers(version string, repo SessionRepository, config AuthConfig, media MediaConfig, bindings []SupervisedMediaBinding) (http.Handler, func(context.Context) error, error) {
	return newSupervisedMediaWorkers(version, repo, config, media, bindings, nil)
}

func newSupervisedMediaWorkers(version string, repo SessionRepository, config AuthConfig, media MediaConfig, bindings []SupervisedMediaBinding, checks map[int64]func(context.Context) error) (http.Handler, func(context.Context) error, error) {
	if len(bindings) == 0 {
		return nil, nil, workersupervisor.ErrBinding
	}
	viewers := make(chan struct{}, cliMediaClients)
	pipes := make(cameraPipes, len(bindings))
	runners := make([]func(context.Context) error, 0, len(bindings))
	for _, b := range bindings {
		id, supervisor := b.CameraID, b.Supervisor
		if id <= 0 || pipes[id] != nil || supervisor.Pin == nil || supervisor.Launcher == nil {
			return nil, nil, workersupervisor.ErrBinding
		}
		active := new(atomic.Pointer[CLIMediaPipe])
		pipes[id] = active
		runners = append(runners, func(parent context.Context) error {
			ctx, cancel := context.WithCancelCause(parent)
			defer cancel(nil)
			supervisor.Pin = b.mediaPin(viewers, active, cancel)
			if check := checks[id]; check != nil {
				pin := supervisor.Pin
				supervisor.Pin = func(attempt context.Context) (workersupervisor.Generation, error) {
					g, err := pin(attempt)
					if err == nil && g.Feed != nil && g.Release != nil {
						g.Release = monitorSource(attempt, check, cancel, g.Release)
					}
					return g, err
				}
			}
			err := supervisor.Run(ctx, id, b.Source)
			if err == context.Canceled && context.Cause(ctx) == workersupervisor.ErrBinding {
				return workersupervisor.ErrBinding
			}
			return err
		})
	}
	h, err := newPipeHTTP(version, repo, config, media, pipes)
	if err != nil {
		return nil, nil, err
	}
	var started atomic.Bool
	run := func(parent context.Context) error {
		if parent == nil || !started.CompareAndSwap(false, true) {
			return workersupervisor.ErrBinding
		}
		if len(runners) == 1 {
			return runners[0](parent)
		}
		var wg sync.WaitGroup
		errs := make([]error, len(runners))
		for i, start := range runners {
			wg.Go(func() { errs[i] = start(parent) })
		}
		wg.Wait()
		for _, err := range errs {
			if err != parent.Err() {
				return errors.Join(errs...)
			}
		}
		return parent.Err()
	}
	return h, run, nil
}

func (b SupervisedMediaBinding) mediaPin(viewers chan struct{}, active *atomic.Pointer[CLIMediaPipe], cancel context.CancelCauseFunc) func(context.Context) (workersupervisor.Generation, error) {
	return func(attempt context.Context) (workersupervisor.Generation, error) {
		g, err := b.Supervisor.Pin(attempt)
		if err != nil || g.Release == nil {
			return g, err
		}
		m := newPipeGeneration(attempt, b.CameraID, viewers)
		binding := g.Binding
		m.bindSource(&binding, func() { cancel(workersupervisor.ErrBinding) })
		observe, release := g.Accept, g.Release
		g.Accept = func(ctx context.Context, r stagingpipe.Record) error {
			if observe != nil {
				if err := observe(ctx, r); err != nil {
					return err
				}
			}
			wasReady := m.published
			if err := m.accept(r); err != nil {
				return err
			}
			if !wasReady && m.published && ctx.Err() == nil {
				active.Store(m)
			}
			return nil
		}
		g.Release = func() error {
			m.invalidate(context.Canceled)
			active.Store(nil)
			return release()
		}
		return g, nil
	}
}
