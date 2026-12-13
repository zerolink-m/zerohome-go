//go:build linux && staging_media

package httpapi

import (
	"context"
	"errors"
	"net/http"

	"github.com/zerolink-m/zerohome-go/internal/media/hls"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
)

// Keep this exact tuple and path in sync with scripts/staging/media-launcher.sh.
// This check does not attest to isolation: the CLI must verify the launcher
// guard before creating a runtime, not merely trust an environment variable.
const stagingMediaURL = "rtsp://10.77.0.2:8554/synthetic"

// StagingMedia owns one already-running synthetic source and its local HLS
// rendition. It never consults the repository and does not restart processes.
type StagingMedia struct {
	stream  *fixtureCameraStream
	hls     *scratchHLSService
	process *hls.Supervisor
	cancel  context.CancelFunc
	done    chan struct{}
}

// StartStagingMedia starts the media fixture after the caller has verified the
// staging launcher. Pass the launcher's exact URL, without normalization.
// Use WaitReady to wait for HLS output and Close to reap both runs.
func StartStagingMedia(ctx context.Context, cameraID int64, source string) (*StagingMedia, error) {
	return startStagingMedia(ctx, cameraID, source, ingest.RunRTSPGenerationWithProcessGroup, hls.ProcessOptions{})
}

func startStagingMedia(ctx context.Context, cameraID int64, source string, run ingest.Runner, opts hls.ProcessOptions) (*StagingMedia, error) {
	if cameraID <= 0 {
		return nil, errors.New("staging media requires a positive fixture camera ID")
	}
	if source != stagingMediaURL {
		return nil, errors.New("staging media requires the launcher's synthetic RTSP fixture")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	hub := ingest.New(0, 0)
	gen := hub.Reset(nil)
	svc := newScratchHLSService(ctx, 3, 5, opts)
	// Start HLS first so it is subscribed to this generation from the start.
	process, err := svc.start(cameraID, hub, false) // never follow a replacement or retry a failed child
	if err != nil {
		cancel()
		svc.Close()
		return nil, err
	}
	m := &StagingMedia{
		stream: &fixtureCameraStream{id: cameraID, hub: hub, generation: gen, ctx: ctx, viewers: make(chan struct{}, 64)},
		hls:    svc, process: process, cancel: cancel, done: make(chan struct{}),
	}
	ingestDone := make(chan struct{})
	go func() {
		defer close(ingestDone)
		hub.Reset(run(ctx, hub, gen, source))
	}()
	go func() {
		defer close(m.done)
		select {
		case <-ctx.Done():
		case <-ingestDone:
		case <-process.Done():
		}
		cancel()
		svc.Close()
		<-ingestDone
	}()
	return m, nil
}

// WaitReady waits for HLS to publish a playlist. Canceling this wait does not
// stop the runtime; its lifetime is governed by the startup context or Close.
func (m *StagingMedia) WaitReady(ctx context.Context) error {
	return m.process.WaitReady(ctx)
}

// Close cancels both runs and waits for process reaping and scratch cleanup.
func (m *StagingMedia) Close() {
	m.cancel()
	<-m.done
}

// NewWithAccountsAndStagingMedia binds only the read side of media to the HTTP
// server. Normal authentication and camera access checks still apply.
func NewWithAccountsAndStagingMedia(version string, repo SessionRepository, config AuthConfig, media MediaConfig, runtime *StagingMedia) (http.Handler, error) {
	if runtime == nil || runtime.stream == nil {
		return nil, errors.New("staging media runtime is required")
	}
	if _, ok := repo.(cameraStreamRepository); !ok {
		return nil, errors.New("staging media requires a camera stream repository")
	}
	s, err := newServerWithAccountsAndMedia(version, repo, config, media)
	if err != nil {
		return nil, err
	}
	s.fixtureCameraStream = runtime.stream
	s.localHLS = runtime.hls
	return s, nil
}
