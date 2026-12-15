package httpapi

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

// StandalonePipes owns one fixed generation per operator entry. Handler is a
// single startup step; Close must follow it before the database is closed.
type StandalonePipes struct {
	list         []store.StandaloneCamera
	pipes        []*CLIMediaPipe
	failed, done chan struct{}
	release      []func() error
	close        sync.Once
	started      bool
}

// StartStandalonePipes consumes consecutive inherited read ends in list order.
// The external supervisor is responsible for exclusive, isolated writers.
func StartStandalonePipes(list []store.StandaloneCamera) (*StandalonePipes, error) {
	if !store.ValidStandaloneList(list) {
		return nil, store.ErrStandaloneAllowlist
	}
	files, err := adoptMediaPipes(len(list))
	if err != nil {
		return nil, err
	}
	g := &StandalonePipes{list: slices.Clone(list), failed: make(chan struct{}), done: make(chan struct{})}
	viewers := make(chan struct{}, cliMediaClients)
	var first sync.Once
	var wg sync.WaitGroup
	for i, c := range list {
		m := receiveMediaWorker(context.Background(), c.CameraID, files[i])
		m.stream.viewers = viewers
		g.pipes = append(g.pipes, m)
		wg.Go(func() { <-m.Done(); first.Do(func() { close(g.failed) }) })
	}
	go func() { wg.Wait(); close(g.done) }()
	return g, nil
}

var errPipesStopped = errors.New("standalone media unavailable")

// Startup is all-or-nothing. Once serving, only the last exit stops HTTP.
func (g *StandalonePipes) WaitReady(ctx context.Context) error {
	for _, m := range g.pipes {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-g.failed:
			return errPipesStopped
		case <-m.ready:
		}
	}
	for _, m := range g.pipes {
		if m.stream.ctx.Err() != nil {
			return errPipesStopped
		}
	}
	return ctx.Err()
}
func (g *StandalonePipes) Done() <-chan struct{} { return g.done }
func (g *StandalonePipes) Err() error {
	<-g.done
	for _, m := range g.pipes {
		if m.Err() != nil {
			return errPipesStopped
		}
	}
	return nil
}
func (g *StandalonePipes) Close() {
	g.close.Do(func() {
		for _, m := range g.pipes {
			m.cancel()
		}
		<-g.done
		for _, stop := range g.release {
			_ = stop()
		}
	})
}

// A fresh snapshot after media readiness binds every header before any route
// becomes reachable. Monitors use the pipe lifetime, not the startup timeout.
func (g *StandalonePipes) Handler(ctx context.Context, version string, repo store.Store, auth AuthConfig, media MediaConfig) (http.Handler, error) {
	if g.started {
		return nil, errPipesStopped
	}
	g.started = true
	if err := g.WaitReady(ctx); err != nil {
		return nil, err
	}
	sources, err := repo.ResolveStandaloneSources(ctx, g.list)
	if err != nil {
		return nil, err
	}
	slots := make(cameraPipes, len(g.list))
	scoped := standaloneRepository{Store: repo, cameras: make(map[int64]store.StandaloneCamera)}
	for i, c := range g.list {
		m := g.pipes[i]
		if !m.stream.verifySource(sources[c.CameraID]) {
			return nil, store.ErrStandaloneSource
		}
		slot := new(atomic.Pointer[CLIMediaPipe])
		slot.Store(m)
		slots[c.CameraID] = slot
		scoped.cameras[c.CameraID] = c
	}
	h, err := newPipeHTTP(version, scoped, auth, media, slots)
	if err != nil {
		return nil, err
	}
	for i, c := range g.list {
		m, src := g.pipes[i], sources[c.CameraID]
		stop := monitorSource(m.stream.ctx, func(probe context.Context) error {
			return repo.RevalidateStandaloneSource(probe, c, src)
		}, func(error) { m.cancel() }, func() error { return nil })
		g.release = append(g.release, stop)
	}
	return h, nil
}

// Viewer visibility alone is not the operator's owner grant. Check both even
// between monitor ticks, including for administrative viewers.
type standaloneRepository struct {
	store.Store
	cameras map[int64]store.StandaloneCamera
}

func (s standaloneRepository) ReadCameraStreamSource(ctx context.Context, p store.Principal, id int64) (store.CameraStreamSource, error) {
	c, ok := s.cameras[id]
	if !ok {
		return store.CameraStreamSource{}, store.ErrCameraNotFound
	}
	return s.Store.ReadStandaloneSource(ctx, p, c)
}
