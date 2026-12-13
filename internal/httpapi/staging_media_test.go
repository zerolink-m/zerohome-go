//go:build linux && staging_media

package httpapi

import (
	"context"
	"encoding/binary"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/hls"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

func TestStagingMediaRejectsOtherSources(t *testing.T) {
	for _, tc := range []struct {
		id  int64
		url string
	}{
		{0, stagingMediaURL},
		{42, ""},
		{42, "rtsp://user:never-echo@10.77.0.2:8554/synthetic"},
		{42, "rtsp://fixture.invalid:8554/synthetic"},
		{42, "rtsp://10.77.0.2:8555/synthetic"},
		{42, stagingMediaURL + "?query=never-echo"},
		{42, " " + stagingMediaURL},
	} {
		m, err := StartStagingMedia(t.Context(), tc.id, tc.url)
		if m != nil || err == nil || strings.Contains(err.Error(), "rtsp://") || strings.Contains(err.Error(), "never-echo") {
			t.Fatalf("expected a redacted validation error, got %v", err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if m, err := StartStagingMedia(ctx, 42, stagingMediaURL); m != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled start: %v", err)
	}
}

type stagingRouteRepo struct {
	stubAccounts
	cameraErr   error
	cameraCalls int
}

func (r *stagingRouteRepo) ReadCameraStreamSource(_ context.Context, p store.Principal, id int64) (store.CameraStreamSource, error) {
	r.cameraCalls++
	if p.UserID != 5 || id != 42 {
		return store.CameraStreamSource{}, store.ErrCameraNotFound
	}
	// Not a valid configured address. A stage request must never parse it or
	// use it to start or replace the launcher's ingest.
	return store.CameraStreamSource{Address: "rtsp://never-echo@camera.invalid/"}, r.cameraErr
}

func TestStagingMediaRoutesReadOnePrestartedGeneration(t *testing.T) {
	var starts atomic.Int32
	opts, scratch := stagingHLSOptions(t, scratchHLSChild)
	m, err := startStagingMedia(t.Context(), 42, stagingMediaURL, func(ctx context.Context, hub *ingest.Hub, gen uint64, source string) error {
		starts.Add(1)
		if source != stagingMediaURL {
			return errors.New("unexpected ingest source")
		}
		if err := hub.FeedRemote(gen, []byte("publish\n"), nil); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	}, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := m.WaitReady(ctx); err != nil {
		t.Fatalf("wait before any HTTP request: %v", err)
	}

	repo := &stagingRouteRepo{stubAccounts: stubAccounts{stubSessions: stubSessions{p: store.Principal{UserID: 5}}}}
	h, err := NewWithAccountsAndStagingMedia("", repo, AuthConfig{}, MediaConfig{}, m)
	if err != nil {
		t.Fatal(err)
	}
	unwired, err := NewWithAccountsAndMedia("", repo, AuthConfig{}, MediaConfig{})
	if err != nil {
		t.Fatal(err)
	}
	const stream = "/v1/cams/42/stream"
	const playlist = localHLSTestBase + "playlist.m3u8"
	var segment string
	for _, tc := range []struct {
		name, path, auth string
		rangeHeader      string
		cameraErr        error
		status, lookups  int
	}{
		{name: "unauthenticated stream", path: stream, status: 401},
		{name: "unauthenticated playlist", path: playlist, status: 401},
		{name: "wrong stream ID", path: "/v1/cams/43/stream", auth: localHLSTestSession, status: 404},
		{name: "wrong playlist ID", path: "/v1/cams/43/hls/playlist.m3u8", auth: localHLSTestSession, status: 404},
		{name: "hidden stream", path: stream, auth: localHLSTestSession, cameraErr: store.ErrCameraNotFound, status: 404, lookups: 1},
		{name: "hidden playlist", path: playlist, auth: localHLSTestSession, cameraErr: store.ErrCameraNotFound, status: 404, lookups: 1},
		{name: "first subscriber", path: stream + "?url=rtsp%3A%2F%2Fnever-echo.invalid", auth: localHLSTestSession, status: 200, lookups: 1},
		{name: "second subscriber", path: stream, auth: localHLSTestSession, status: 200, lookups: 1},
		{name: "playlist", path: playlist, auth: localHLSTestSession, status: 200, lookups: 1},
		{name: "segment range", auth: localHLSTestSession, rangeHeader: "bytes=2-4", status: 206, lookups: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := tc.path
			if path == "" {
				if segment == "" {
					t.Fatal("no playlist segment")
				}
				path = localHLSTestBase + segment
			}
			repo.cameraCalls, repo.cameraErr = 0, tc.cameraErr
			r := localHLSTestRequest(http.MethodGet, path, tc.auth)
			r.Header.Set("Range", tc.rangeHeader)
			requestCtx, stop := context.WithCancel(r.Context())
			defer stop()
			w := &cameraStreamRecorder{ResponseRecorder: httptest.NewRecorder(), onFlush: stop}
			h.ServeHTTP(w, r.WithContext(requestCtx))
			if w.Code != tc.status || repo.cameraCalls != tc.lookups || strings.Contains(w.Body.String(), "never-echo") {
				t.Fatalf("status=%d lookups=%d body=%q", w.Code, repo.cameraCalls, w.Body)
			}
			switch {
			case tc.status != http.StatusOK && tc.status != http.StatusPartialContent:
			case strings.HasPrefix(path, stream):
				if w.Header().Get("Content-Type") != "video/mp4" || w.Body.String() != "publish\n" || w.flushes != 1 {
					t.Fatal("did not receive fixture bytes")
				}
			case path == playlist:
				segment = scratchHLSSegmentName(t, w.Body.String())
			case w.Body.String() != "234":
				t.Fatalf("unexpected segment range %q", w.Body)
			}
		})
	}

	for _, path := range []string{stream, playlist} {
		w := &cameraStreamRecorder{ResponseRecorder: httptest.NewRecorder()}
		unwired.ServeHTTP(w, localHLSTestRequest(http.MethodGet, path, localHLSTestSession))
		if w.Code != http.StatusNotFound {
			t.Errorf("unexpected enabled route in unconfigured server: %d", w.Code)
		}
	}
	m.Close()
	w := &cameraStreamRecorder{ResponseRecorder: httptest.NewRecorder()}
	h.ServeHTTP(w, localHLSTestRequest(http.MethodGet, stream, localHLSTestSession))
	if w.Code != http.StatusServiceUnavailable || starts.Load() != 1 {
		t.Fatalf("request after stop: status=%d starts=%d", w.Code, starts.Load())
	}
	assertScratchHLSClean(t, scratch, m.stream.hub)
}

func TestStagingMediaFailsClosedWhenARunExits(t *testing.T) {
	for _, reason := range []string{"ingest exits", "HLS exits", "generation replaced", "parent canceled"} {
		t.Run(reason, func(t *testing.T) {
			parent, cancel := context.WithCancel(t.Context())
			defer cancel()
			script := scratchHLSChild
			if reason == "HLS exits" {
				script = "#!/bin/sh\nexit 1\n"
			}
			opts, scratch := stagingHLSOptions(t, script)
			m, err := startStagingMedia(parent, 42, stagingMediaURL, func(ctx context.Context, _ *ingest.Hub, _ uint64, _ string) error {
				if reason == "ingest exits" {
					return ingest.ErrProcessStart
				}
				<-ctx.Done()
				return ctx.Err()
			}, opts)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(m.Close)
			if reason == "parent canceled" {
				cancel()
			}
			if reason == "generation replaced" {
				m.stream.hub.Reset(nil) // runner still alive: only pinned HLS can fail this runtime closed
			}
			select {
			case <-m.done:
			case <-time.After(5 * time.Second):
				t.Fatal("runtime did not stop both runs")
			}
			if err := m.WaitReady(t.Context()); err == nil {
				t.Fatal("terminated HLS claimed readiness")
			}
			assertScratchHLSClean(t, scratch, m.stream.hub)
		})
	}
}

// Run the compiled tagged test binary as a media-launcher.sh workload. This
// uses the real RTSP ingest and HLS subprocesses but no HTTP listener or DB.
func TestStagingMediaLauncherFixture(t *testing.T) {
	source := os.Getenv("ZEROHOME_STAGING_MEDIA_URL")
	if source == "" {
		t.Skip("run this test under the isolated staging media launcher")
	}
	scratch := t.TempDir()
	t.Setenv("TMPDIR", scratch)
	lifetime, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	m, err := StartStagingMedia(lifetime, 42, source)
	if err != nil {
		t.Fatalf("start staging media: %v", err)
	}
	defer m.Close()
	if err := m.WaitReady(lifetime); err != nil {
		t.Fatalf("wait for HLS: %v", err)
	}
	repo := &stagingRouteRepo{stubAccounts: stubAccounts{stubSessions: stubSessions{p: store.Principal{UserID: 5}}}}
	h, err := NewWithAccountsAndStagingMedia("", repo, AuthConfig{}, MediaConfig{}, m)
	if err != nil {
		t.Fatal(err)
	}
	r := localHLSTestRequest(http.MethodGet, "/v1/cams/42/stream", localHLSTestSession)
	ctx, stop := context.WithTimeout(lifetime, 10*time.Second)
	defer stop()
	w := &cameraStreamRecorder{ResponseRecorder: httptest.NewRecorder()}
	w.onFlush = func() {
		if w.flushes == 2 {
			stop()
		}
	}
	h.ServeHTTP(w, r.WithContext(ctx))
	if w.Code != http.StatusOK || w.Header().Get("Content-Type") != "video/mp4" || w.flushes != 2 {
		t.Fatalf("expected fMP4 init and fragment, got status %d and %d flushes", w.Code, w.flushes)
	}
	data := w.Body.Bytes()
	for _, kind := range []string{"ftyp", "moov", "moof", "mdat"} {
		if len(data) < 8 || string(data[4:8]) != kind {
			t.Fatalf("expected %s box", kind)
		}
		size := binary.BigEndian.Uint32(data[:4])
		if size <= 8 || uint64(size) > uint64(len(data)) {
			t.Fatalf("incomplete %s box", kind)
		}
		data = data[size:]
	}
	if len(data) != 0 {
		t.Fatal("unexpected bytes after fMP4 fragment")
	}

	getHLS := func(asset string) *httptest.ResponseRecorder {
		t.Helper()
		w := httptest.NewRecorder()
		r := localHLSTestRequest(http.MethodGet, localHLSTestBase+asset, localHLSTestSession)
		h.ServeHTTP(w, r.WithContext(lifetime))
		if w.Code != http.StatusOK {
			t.Fatalf("unexpected HLS status %d", w.Code)
		}
		return w
	}
	playlist := getHLS("playlist.m3u8")
	if playlist.Header().Get("Content-Type") != "application/vnd.apple.mpegurl" || !strings.HasPrefix(playlist.Body.String(), "#EXTM3U\n") {
		t.Fatal("did not receive an HLS playlist")
	}
	segment := getHLS(scratchHLSSegmentName(t, playlist.Body.String()))
	ts := segment.Body.Bytes()
	if segment.Header().Get("Content-Type") != "video/mp2t" || len(ts) < 2*188 || len(ts)%188 != 0 || ts[0] != 0x47 || ts[188] != 0x47 {
		t.Fatal("did not receive an MPEG-TS segment")
	}
	m.Close()
	assertScratchHLSClean(t, scratch, m.stream.hub)
}

func stagingHLSOptions(t *testing.T, child string) (hls.ProcessOptions, string) {
	t.Helper()
	scratch := t.TempDir()
	t.Setenv("TMPDIR", scratch)
	binary := filepath.Join(t.TempDir(), "hls-child")
	if err := os.WriteFile(binary, []byte(child), 0700); err != nil {
		t.Fatal(err)
	}
	return hls.ProcessOptions{Binary: binary, ReadyTimeout: 5 * time.Second}, scratch
}
