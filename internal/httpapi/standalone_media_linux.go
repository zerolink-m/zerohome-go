package httpapi

import (
	"context"
	"net/http"
	"os/exec"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/workersupervisor"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// StandaloneMediaTransport is trusted, concurrency-safe application wiring.
// Pin must independently attest the actual input, not just echo the supplied
// source. A non-nil Release transfers cleanup responsibility even on error.
// Launcher must provide the isolation required by workersupervisor.Supervisor.
// Both callbacks must be bounded and cancellation-aware.
type StandaloneMediaTransport struct {
	Pin      func(context.Context, store.StandaloneCamera, store.CameraStreamSource) (workersupervisor.Generation, error)
	Launcher func(context.Context, store.StandaloneCamera) (*exec.Cmd, error)
}

// NewWithAccountsAndStandaloneMediaWorkers resolves an explicit operator list
// against the same store used for HTTP authorization. No input is pinned and
// no worker is launched until the caller starts run. Cancel and join run before
// closing the database. Active leases are checked every second with a two-second
// timeout. Failed checks revoke that camera and require a fresh constructor.
func NewWithAccountsAndStandaloneMediaWorkers(ctx context.Context, version string, repo store.Store, config AuthConfig, media MediaConfig, list []store.StandaloneCamera, transport StandaloneMediaTransport) (http.Handler, func(context.Context) error, error) {
	if ctx == nil || transport.Pin == nil || transport.Launcher == nil {
		return nil, nil, workersupervisor.ErrBinding
	}
	sources, err := repo.ResolveStandaloneSources(ctx, list)
	if err != nil {
		return nil, nil, err
	}
	bindings := make([]SupervisedMediaBinding, 0, len(list))
	checks := make(map[int64]func(context.Context) error, len(list))
	for _, camera := range list {
		src := sources[camera.CameraID]
		bindings = append(bindings, transport.binding(repo, camera, src))
		checks[camera.CameraID] = func(ctx context.Context) error {
			return repo.RevalidateStandaloneSource(ctx, camera, src)
		}
	}
	return newSupervisedMediaWorkers(version, repo, config, media, bindings, checks)
}

func (t StandaloneMediaTransport) binding(repo store.Store, camera store.StandaloneCamera, src store.CameraStreamSource) SupervisedMediaBinding {
	return SupervisedMediaBinding{CameraID: camera.CameraID, Source: src, Supervisor: workersupervisor.Supervisor{
		Pin: func(ctx context.Context) (workersupervisor.Generation, error) {
			if err := repo.RevalidateStandaloneSource(ctx, camera, src); err != nil {
				return workersupervisor.Generation{}, workersupervisor.ErrBinding
			}
			g, err := t.Pin(ctx, camera, src)
			// Pin may have blocked while ownership or configuration changed.
			if err == nil && g.Release != nil {
				err = repo.RevalidateStandaloneSource(ctx, camera, src)
			}
			if err != nil {
				if g.Release != nil {
					// Supervisor does not own failed Pins. Transfer only cleanup
					// as an unlaunchable lease so ErrCleanup retains precedence.
					return workersupervisor.Generation{Release: g.Release}, nil
				}
				return workersupervisor.Generation{}, workersupervisor.ErrBinding
			}
			return g, nil
		},
		Launcher: func(ctx context.Context) (*exec.Cmd, error) { return t.Launcher(ctx, camera) },
	}}
}

// One outstanding check per lease, including while there are no viewers. Each
// check uses its own short-lived store transaction. Fail closed even on a
// transient outage: only fresh operator wiring can authorize a replacement.
func monitorSource(attempt context.Context, check func(context.Context) error, revoke context.CancelCauseFunc, release func() error) func() error {
	ctx, cancel := context.WithCancel(attempt)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			probe, stop := context.WithTimeout(ctx, 2*time.Second)
			err := check(probe)
			failed := err != nil || probe.Err() != nil
			stop()
			if ctx.Err() != nil {
				return
			}
			if failed {
				revoke(workersupervisor.ErrBinding)
				return
			}
		}
	}()
	return func() error {
		cancel()
		<-done
		return release()
	}
}
