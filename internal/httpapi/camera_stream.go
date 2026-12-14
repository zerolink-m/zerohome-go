package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const (
	cameraStreamStartTimeout = 10 * time.Second
	cameraStreamIdleTimeout  = 20 * time.Second
	cameraStreamWriteTimeout = 5 * time.Second
)

type cameraStreamRepository interface {
	ReadCameraStreamSource(context.Context, store.Principal, int64) (store.CameraStreamSource, error)
}

// fixtureCameraStream is a read-only binding to a prestarted hub. Staging
// pins a single generation; supervised cameras sample it once per request.
// Neither mode can resolve sources or start processes.
type fixtureCameraStream struct {
	id           int64
	hub          *ingest.Hub
	generation   uint64
	follow       bool
	ctx          context.Context
	viewers      chan struct{}
	verifySource func(store.CameraStreamSource) bool
}

// Pin one generation for the entire request, including authorization and writes.
type mediaReadKey struct{}
type mediaRead struct {
	stream *fixtureCameraStream
	hls    localHLSService
}

func (s *server) requestMedia(r *http.Request) mediaRead {
	if m, ok := r.Context().Value(mediaReadKey{}).(mediaRead); ok {
		return m
	}
	return mediaRead{s.fixtureCameraStream, s.localHLS}
}

type cameraStreamViewer interface {
	Next(context.Context) ([]byte, error)
}

func (s *server) serveCameraStream(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(cameraStreamRepository)
	if !ok || (s.streamManager == nil && s.fixtureCameraStream == nil) || r.Method != http.MethodGet {
		return false
	}
	path, ok := strings.CutPrefix(r.URL.Path, "/v1/cams/")
	rawID, stream := strings.CutSuffix(path, "/stream")
	if !ok || !stream || rawID == "" || strings.ContainsRune(rawID, '/') {
		return false
	}
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")

	ctl := http.NewResponseController(w)
	start := time.Now() // Real clock for network deadlines, independent of the API clock.
	if err := ctl.SetWriteDeadline(start.Add(cameraStreamStartTimeout + cameraStreamWriteTimeout)); err != nil {
		s.writeError(w, r, s.api.Profile.ByNumber("373"), "Camera stream unavailable")
		return true
	}
	// No request data is needed. Bound any HTTP/1 request-body drain on error.
	if r.ContentLength != 0 {
		if r.ProtoMajor == 1 {
			w.Header().Set("Connection", "close")
			_ = ctl.SetReadDeadline(start.Add(cameraStreamWriteTimeout))
		}
		s.writeError(w, r, s.api.Profile.ByNumber("066"), "Camera stream does not take a request body")
		return true
	}

	now := s.now()
	const capacity, refill = 12, 1
	remaining, retry := s.cameraStreamLimit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		s.writeError(w, r, s.api.Profile.ByNumber("321"), "Too many stream requests")
		return true
	}

	ctx, cancel := context.WithDeadline(r.Context(), start.Add(cameraStreamStartTimeout))
	defer cancel()
	p, err := s.authenticateSession(ctx, r, now)
	if err != nil {
		s.writeSessionItems(w, r, cursedapi.Result{}, err)
		return true
	}
	if p.UserID <= 0 {
		s.writeError(w, r, s.api.Profile.ByNumber("167"), "Invalid session")
		return true
	}
	id, err := strconv.ParseInt(rawID, 10, 64)
	if err != nil || id <= 0 {
		s.writeError(w, r, s.api.Profile.ByNumber("269"), "Invalid camera ID")
		return true
	}

	fixture := s.requestMedia(r).stream
	if fixture != nil && id != fixture.id {
		s.writeError(w, r, s.api.Profile.ByNumber("215"), "Camera not found")
		return true
	}
	fields, err := repo.ReadCameraStreamSource(ctx, p, id)
	if err == nil && fixture != nil && fixture.verifySource != nil && !fixture.verifySource(fields) {
		err = store.ErrCameraNotFound
	}
	switch {
	case errors.Is(err, store.ErrCameraNotFound):
		s.writeError(w, r, s.api.Profile.ByNumber("215"), "Camera not found")
		return true
	case err != nil:
		s.writeError(w, r, s.api.Profile.ByNumber("373"), "Camera stream unavailable")
		return true
	}
	var viewer cameraStreamViewer
	if ctx.Err() == nil && fixture != nil {
		// A prestarted runtime never opens the configured source.
		select {
		case fixture.viewers <- struct{}{}:
			defer func() { <-fixture.viewers }()
			if fixture.ctx.Err() == nil {
				gen := fixture.generation
				if fixture.follow {
					gen = fixture.hub.Generation().ID
				}
				if sub, ok := fixture.hub.SubscribeGeneration(gen); ok {
					// Cancellation may precede producer reap by several seconds.
					defer context.AfterFunc(fixture.ctx, sub.Close)()
					viewer = sub
					defer sub.Close()
				}
			}
		default:
		}
	} else if ctx.Err() == nil {
		source, err := ingest.RTSPSource(fields.Address, fields.Port, fields.Path, fields.Username, fields.Password)
		if err == nil && ctx.Err() == nil {
			if managed, err := s.streamManager.Attach(id, source); err == nil {
				viewer = managed
				defer managed.Close()
			}
		}
	}
	if viewer == nil {
		s.writeError(w, r, s.api.Profile.ByNumber("373"), "Camera stream unavailable")
		return true
	}
	segment, err := viewer.Next(ctx)
	startupTimedOut := errors.Is(ctx.Err(), context.DeadlineExceeded)
	cancel()
	if r.Context().Err() != nil {
		return true
	}
	if err != nil || startupTimedOut || (fixture != nil && fixture.ctx.Err() != nil) {
		// Use our own deadline state, not the runner error, to distinguish a timeout.
		code := "361"
		if startupTimedOut {
			code = "380"
		}
		s.writeError(w, r, s.api.Profile.ByNumber(code), "Camera stream unavailable")
		return true
	}

	w.Header().Set("Content-Type", "video/mp4")
	w.Header().Set("Cursed-Code", "017")
	w.Header().Set("X-Accel-Buffering", "no")
	s.stats.activeFMP4.Add(1)
	defer s.stats.activeFMP4.Add(-1)
	recorder, _ := s.sessions.(cameraWatchRecorder)
	var watchDone chan struct{}
	// Keep the bounded telemetry task within the handler lifetime without
	// holding up media writes.
	defer func() {
		if watchDone != nil {
			<-watchDone
		}
	}()
	for {
		if fixture != nil && fixture.ctx.Err() != nil {
			return true
		}
		if err := ctl.SetWriteDeadline(time.Now().Add(cameraStreamWriteTimeout)); err != nil {
			return true
		}
		if n, err := w.Write(segment); err != nil || n != len(segment) {
			return true
		}
		if err := ctl.Flush(); err != nil {
			return true
		}
		if recorder != nil && watchDone == nil && isCameraMediaFragment(segment) {
			// Launch once per response, even if the write fails. The recorder
			// runs off the media loop so a slow database cannot stall playback.
			at := s.now()
			watchDone = make(chan struct{})
			go func(done chan struct{}) {
				defer close(done)
				recordDeviceActivity(r.Context(), "camera watched", recorder.RecordCameraWatched, id, p, at)
			}(watchDone)
		}
		// Waiting for the camera has its own budget. A connection write deadline
		// left armed here would kill healthy streams between segments.
		if err := ctl.SetWriteDeadline(time.Time{}); err != nil {
			return true
		}
		readCtx, stop := context.WithTimeout(r.Context(), cameraStreamIdleTimeout)
		segment, err = viewer.Next(readCtx)
		stop()
		if err != nil {
			return true // MP4 is already committed; never append an error envelope.
		}
	}
}
