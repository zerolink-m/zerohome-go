package httpapi

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"

	"github.com/zerolink-m/zerohome-go/internal/media/hls"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
)

// CameraRunner is bound by the caller to one isolated, approved RTSP source.
// Publish only to the supplied generation and reap before returning. Neither
// HTTP parameters nor database credentials are passed to the runner.
type CameraRunner func(context.Context, *ingest.Hub, uint64) error

// CameraMedia owns a supervised source and its local HLS rendition. Either
// supervisor's terminal exit tears down both; individual retries do not.
type CameraMedia struct {
	stream  *fixtureCameraStream
	hls     *scratchHLSService
	process *hls.Supervisor
	cancel  context.CancelFunc
	done    chan struct{}
}

// StartCameraMedia is for an isolated worker, not the main HTTP process. The
// launcher must enforce exclusive ownership of id until Done closes, provide
// the trusted absolute HLS executable, and bind run before calling Start.
// Start once, optionally WaitReady, then bind NewWithAccountsAndCameraMedia.
// Always Close before replacing the worker, including after parent cancellation.
func StartCameraMedia(parent context.Context, id int64, run CameraRunner, retry ingest.RestartPolicy, opts hls.ProcessOptions) (*CameraMedia, error) {
	if id <= 0 || run == nil || !filepath.IsAbs(opts.Binary) {
		return nil, errors.New("camera media requires a camera ID, isolated runner and absolute HLS executable")
	}
	if err := parent.Err(); err != nil {
		return nil, err
	}
	// Don't release the source until HLS has subscribed. This also keeps an
	// unsuccessful HLS start from invoking the source runner at all.
	start := make(chan struct{})
	ctx, cancel := context.WithCancel(parent)
	manager, err := ingest.NewSupervisedManager(func(runCtx context.Context, hub *ingest.Hub, gen uint64, _ string) error {
		select {
		case <-runCtx.Done():
			return runCtx.Err()
		case <-start:
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		return run(runCtx, hub, gen)
	}, 1, 0, retry)
	if err != nil {
		cancel()
		return nil, err
	}
	pin, err := manager.Pin(id, "isolated") // private manager; identity only, never a URL
	if err != nil {
		cancel()
		return nil, err
	}
	svc := newScratchHLSService(ctx, 3, 5, opts)
	process, err := svc.Start(id, pin.Hub())
	if err != nil {
		cancel()
		pin.Release()
		_ = manager.Shutdown(context.Background())
		svc.Close()
		return nil, err
	}
	m := &CameraMedia{
		stream: &fixtureCameraStream{id: id, hub: pin.Hub(), follow: true, ctx: ctx, viewers: make(chan struct{}, 64)},
		hls:    svc, process: process, cancel: cancel, done: make(chan struct{}),
	}
	go func() {
		defer close(m.done)
		select {
		case <-ctx.Done():
		case <-pin.Done():
		case <-process.Done():
		}
		cancel() // fence both HTTP paths before waiting for either worker
		pin.Release()
		_ = manager.Shutdown(context.Background())
		svc.Close()
	}()
	close(start)
	return m, nil
}

// WaitReady follows replacements; canceling a wait does not stop the owner.
func (m *CameraMedia) WaitReady(ctx context.Context) error { return m.process.WaitReady(ctx) }

// Done closes only after source reap and HLS scratch cleanup.
func (m *CameraMedia) Done() <-chan struct{} { return m.done }
func (m *CameraMedia) Close()                { m.cancel(); <-m.done }

// NewWithCameraCapabilities adds optional snapshots and live WebRTC to an
// already owned fMP4/HLS runtime. Nil adapters leave their routes disabled.
// Bind live to the hub and generation supplied to CameraRunner. The caller
// owns runtime, must fence it on lease loss, and must rebuild the WebRTC
// binding after a generation change. No encoder is started here.
func NewWithCameraCapabilities(version string, repo SessionRepository, auth AuthConfig, media MediaConfig, runtime *CameraMedia, extract CameraSnapshotExtractor, live *LiveWebRTC) (http.Handler, *WebRTCEncoderInput, error) {
	var h http.Handler
	var err error
	if extract != nil {
		h, err = NewWithAccountsAndCameraSnapshots(version, repo, auth, media, runtime, extract)
	} else {
		h, err = NewWithAccountsAndCameraMedia(version, repo, auth, media, runtime)
	}
	if err != nil || live == nil {
		return h, nil, err
	}
	return h.(*server).bindLiveWebRTC(*live)
}

// NewWithAccountsAndCameraMedia only exposes reads of an already owned camera.
// The caller retains responsibility for closing runtime.
func NewWithAccountsAndCameraMedia(version string, repo SessionRepository, config AuthConfig, media MediaConfig, runtime *CameraMedia) (http.Handler, error) {
	if runtime == nil || runtime.stream == nil || runtime.stream.ctx.Err() != nil {
		return nil, errors.New("active camera media runtime required")
	}
	if _, ok := repo.(cameraStreamRepository); !ok {
		return nil, errors.New("camera media requires a camera stream repository")
	}
	s, err := newServerWithAccountsAndMedia(version, repo, config, media)
	if err != nil {
		return nil, err
	}
	s.motionPhotoStore, s.motionPhotoLegacyStore = media.MotionPhotoStore, media.MotionPhotoLegacyStore
	s.fixtureCameraStream = runtime.stream
	s.localHLS = runtime.hls
	return s, nil
}
