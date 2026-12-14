package httpapi

import (
	"context"
	"net/http"
	"sync/atomic"

	"github.com/zerolink-m/zerohome-go/internal/media/stagingpipe"
	"github.com/zerolink-m/zerohome-go/internal/media/workersupervisor"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// NewWithAccountsAndSupervisedMediaWorker builds one persistent HTTP handler
// and a single-use blocking run function. The caller supplies the authorized
// source, trusted Pin and isolated Launcher, starts run and cancels and joins
// it at shutdown. Requests never start workers. Pin's optional Accept must be
// a synchronous read-only observer. Release still owns external cleanup.
func NewWithAccountsAndSupervisedMediaWorker(version string, repo SessionRepository, config AuthConfig, media MediaConfig, id int64, src store.CameraStreamSource, supervisor workersupervisor.Supervisor) (http.Handler, func(context.Context) error, error) {
	if id <= 0 || supervisor.Pin == nil || supervisor.Launcher == nil {
		return nil, nil, workersupervisor.ErrBinding
	}
	// Keep routes, authorization, rate buckets and both viewer caps in place
	// even before first publication and while the supervisor backs off.
	viewers := make(chan struct{}, cliMediaClients)
	gap := newPipeGeneration(context.Background(), id, viewers)
	gap.cancel()
	gap.stream.verifySource = func(store.CameraStreamSource) bool { return false }
	var active atomic.Pointer[CLIMediaPipe]
	active.Store(gap)
	h, err := newPipeHTTP(version, repo, config, media, active.Load)
	if err != nil {
		return nil, nil, err
	}
	var started atomic.Bool
	run := func(parent context.Context) error {
		if parent == nil || !started.CompareAndSwap(false, true) {
			return workersupervisor.ErrBinding
		}
		ctx, cancel := context.WithCancelCause(parent)
		defer cancel(nil)
		pin := supervisor.Pin
		supervisor.Pin = func(attempt context.Context) (workersupervisor.Generation, error) {
			g, err := pin(attempt)
			if err != nil || g.Release == nil {
				return g, err
			}
			m := newPipeGeneration(attempt, id, viewers)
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
				active.Store(gap)
				return release()
			}
			return g, nil
		}
		err := supervisor.Run(ctx, id, src)
		if err == context.Canceled && context.Cause(ctx) == workersupervisor.ErrBinding {
			return workersupervisor.ErrBinding
		}
		return err
	}
	return h, run, nil
}
