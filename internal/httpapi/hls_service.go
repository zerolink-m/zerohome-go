package httpapi

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io/fs"
	"sync"

	"github.com/zerolink-m/zerohome-go/internal/media/hls"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// scratchHLSService owns explicitly started scratch processes over caller-owned
// ingest hubs. Its parent context is the service lifetime, never a request.
// HTTP methods only read published media; they cannot start or restart a run.
type scratchHLSService struct {
	ctx            context.Context
	cancel         context.CancelFunc
	window, retain int
	opts           hls.ProcessOptions

	mu      sync.RWMutex
	cameras map[int64]*scratchHLSCamera
}

type scratchHLSCamera struct {
	timeline *hls.Timeline
	process  *hls.Supervisor
	stopping bool
}

var _ localHLSService = (*scratchHLSService)(nil)

// newScratchHLSService does not start any processes. Call Close to wait for
// scratch cleanup, even if the parent context has already been canceled.
func newScratchHLSService(parent context.Context, window, retain int, opts hls.ProcessOptions) *scratchHLSService {
	ctx, cancel := context.WithCancel(parent)
	return &scratchHLSService{
		ctx: ctx, cancel: cancel, window: window, retain: retain, opts: opts,
		cameras: make(map[int64]*scratchHLSCamera),
	}
}

// Start follows replacements on this camera's hub until stopped or retries
// are exhausted. Explicit restarts reuse the camera timeline after cleanup.
func (s *scratchHLSService) Start(id int64, hub *ingest.Hub) (*hls.Supervisor, error) {
	return s.start(id, hub, true)
}

func (s *scratchHLSService) start(id int64, hub *ingest.Hub, follow bool) (*hls.Supervisor, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}
	if id <= 0 {
		return nil, store.ErrCameraNotFound
	}
	camera := s.cameras[id]
	if camera == nil {
		timeline, err := hls.New(s.window, s.retain)
		if err != nil {
			return nil, err
		}
		camera = &scratchHLSCamera{timeline: timeline}
	} else {
		select {
		case <-camera.process.Done():
		default:
			return nil, hls.ErrActive
		}
	}
	process, err := hls.StartSupervisor(s.ctx, camera.timeline, hub, s.opts, follow)
	if err != nil {
		return nil, err
	}
	camera.process, camera.stopping = process, false
	s.cameras[id] = camera
	return process, nil
}

// Stop fences reads, cancels the current run and waits for cleanup. The
// returned terminal error follows Process.Stop (normally context.Canceled).
func (s *scratchHLSService) Stop(id int64) error {
	s.mu.Lock()
	camera := s.cameras[id]
	if camera == nil {
		s.mu.Unlock()
		return store.ErrCameraNotFound
	}
	camera.stopping = true
	process := camera.process
	s.mu.Unlock()
	return process.Stop()
}

// Close cancels all runs, fences starts and waits for scratch cleanup.
// Individual terminal errors are available through the returned processes.
func (s *scratchHLSService) Close() {
	s.cancel()
	// Synchronize with any Start that already passed the cancellation check.
	s.mu.RLock()
	processes := make([]*hls.Supervisor, 0, len(s.cameras))
	for _, camera := range s.cameras {
		processes = append(processes, camera.process)
	}
	s.mu.RUnlock()
	for _, process := range processes {
		_ = process.Wait()
	}
}

func (s *scratchHLSService) Playlist(ctx context.Context, id int64) (string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	camera, err := s.readCamera(ctx, id)
	if err != nil {
		return "", err
	}
	body := camera.process.Playlist()
	if body == "" {
		return "", fs.ErrNotExist
	}
	return body, nil
}

func (s *scratchHLSService) OpenSegment(ctx context.Context, id int64, name string) (localHLSSegment, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	camera, err := s.readCamera(ctx, id)
	if err != nil {
		return localHLSSegment{}, err
	}
	if !validLocalHLSSegment(name) {
		return localHLSSegment{}, fs.ErrNotExist
	}
	file, err := camera.process.OpenSegment(name)
	if err != nil {
		return localHLSSegment{}, err
	}
	info, err := file.Stat()
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		_ = file.Close()
		return localHLSSegment{}, err
	}
	modified := info.ModTime().UTC()
	// The retained basename includes a run-unique namespace. Finished segments
	// are immutable, so validators need not read or hash their media bytes.
	version := fmt.Sprintf("%s:%d:%d", name, info.Size(), modified.UnixNano())
	return localHLSSegment{
		File: file, Size: info.Size(), LastModified: modified,
		ETag: fmt.Sprintf(`"%x"`, sha256.Sum256([]byte(version))),
	}, nil
}

// readCamera requires at least a read lock. A managed camera without a live
// run has missing assets, distinct from an ID never managed by this service.
func (s *scratchHLSService) readCamera(ctx context.Context, id int64) (*scratchHLSCamera, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	camera := s.cameras[id]
	if camera == nil {
		return nil, store.ErrCameraNotFound
	}
	if camera.stopping || s.ctx.Err() != nil {
		return nil, fs.ErrNotExist
	}
	select {
	case <-camera.process.Done():
		return nil, fs.ErrNotExist
	default:
		return camera, nil
	}
}
