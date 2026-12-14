package httpapi

import (
	"context"
	"net/http"
	"os/exec"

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
// closing the database. Configuration changes require a fresh constructor.
func NewWithAccountsAndStandaloneMediaWorkers(ctx context.Context, version string, repo store.Store, config AuthConfig, media MediaConfig, list []store.StandaloneCamera, transport StandaloneMediaTransport) (http.Handler, func(context.Context) error, error) {
	if ctx == nil || transport.Pin == nil || transport.Launcher == nil {
		return nil, nil, workersupervisor.ErrBinding
	}
	sources, err := repo.ResolveStandaloneSources(ctx, list)
	if err != nil {
		return nil, nil, err
	}
	bindings := make([]SupervisedMediaBinding, 0, len(list))
	for _, camera := range list {
		bindings = append(bindings, transport.binding(repo, camera, sources[camera.CameraID]))
	}
	return NewWithAccountsAndSupervisedMediaWorkers(version, repo, config, media, bindings)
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
