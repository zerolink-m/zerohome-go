package httpapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type cameraMediaRepo struct {
	stubAccounts
	hidden bool
}

func (r *cameraMediaRepo) ReadCameraStreamSource(_ context.Context, p store.Principal, id int64) (store.CameraStreamSource, error) {
	if r.hidden || p.UserID != 5 || id != 42 {
		return store.CameraStreamSource{}, store.ErrCameraNotFound
	}
	return store.CameraStreamSource{Address: "rtsp://never-use.invalid/"}, nil
}

func cameraMediaHandler(t *testing.T, m *CameraMedia) (http.Handler, *cameraMediaRepo) {
	t.Helper()
	repo := &cameraMediaRepo{stubAccounts: stubAccounts{stubSessions: stubSessions{p: store.Principal{UserID: 5}}}}
	h, err := NewWithAccountsAndCameraMedia("", repo, AuthConfig{}, MediaConfig{}, m)
	if err != nil {
		t.Fatal(err)
	}
	return h, repo
}

var cameraMediaRetry = ingest.RestartPolicy{Initial: time.Millisecond, Max: time.Millisecond, Stable: time.Minute, MaxRetries: 1}

const cameraMediaStream = "/v1/cams/42/stream"
const cameraMediaPlaylist = localHLSTestBase + "playlist.m3u8"

func TestCameraMediaHTTPRollover(t *testing.T) {
	t.Setenv("ZEROHOME_TEST_HLS_FRAMED", "1")
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	opts, scratch := scratchHLSOptions(t)
	loss := make(chan struct{}, 1)
	var starts, active atomic.Int32
	run := func(c context.Context, hub *ingest.Hub, gen uint64) error {
		if active.Add(1) != 1 {
			t.Error("overlapping runners")
		}
		defer active.Add(-1)
		if uint64(starts.Add(1)) != gen {
			t.Error("unexpected generation")
		}
		boxes := []byte(fmt.Sprintf("\x00\x00\x00\x08ftyp\x00\x00\x00\x08moof\x00\x00\x00\x00mdatgeneration-%d\n", gen))
		boxes[19] = byte(len(boxes) - 16)
		if err := hub.Feed(gen, boxes); err != nil {
			return err
		}
		select {
		case <-loss:
			return ingest.ErrProcessExit
		case <-c.Done():
			return c.Err()
		}
	}
	m, err := StartCameraMedia(ctx, 42, run, cameraMediaRetry, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	h, repo := cameraMediaHandler(t, m)
	get := func(path, token string, status int) string {
		t.Helper()
		r := localHLSTestRequest(http.MethodGet, path, token).WithContext(ctx)
		w := &cameraStreamRecorder{ResponseRecorder: httptest.NewRecorder()}
		h.ServeHTTP(w, r)
		if w.Code != status || strings.Contains(w.Body.String(), "never-use") {
			t.Fatalf("%s: %d %q", path, w.Code, w.Body)
		}
		return w.Body.String()
	}
	for _, path := range []string{cameraMediaPlaylist, cameraMediaStream} {
		get(path, "", 401)
		get(strings.Replace(path, "42", "43", 1), localHLSTestSession, 404)
		repo.hidden = true
		get(path, localHLSTestSession, 404)
		repo.hidden = false
	}
	var stale string
	for gen := 1; gen <= 2; gen++ {
		if err := m.WaitReady(ctx); err != nil {
			t.Fatal(err)
		}
		body := get(cameraMediaPlaylist, localHLSTestSession, 200)
		if gen == 2 {
			if !strings.Contains(body, "#EXT-X-MEDIA-SEQUENCE:1\n#EXT-X-DISCONTINUITY\n") {
				t.Fatalf("no continuity: %q", body)
			}
			get(stale, localHLSTestSession, 404)
		}
		stale = localHLSTestBase + scratchHLSSegmentName(t, body)
		get(stale, "", 401)
		repo.hidden = true
		get(stale, localHLSTestSession, 404)
		repo.hidden = false
		marker := fmt.Sprintf("generation-%d", gen)
		if got := get(stale, localHLSTestSession, 200); got != marker {
			t.Fatalf("HLS: %q", got)
		}
		w := &cameraStreamRecorder{ResponseRecorder: httptest.NewRecorder()}
		w.onFlush = func() {
			if w.flushes == 2 {
				loss <- struct{}{}
			}
		}
		r := localHLSTestRequest(http.MethodGet, cameraMediaStream+"?url=never-use", localHLSTestSession)
		h.ServeHTTP(w, r.WithContext(ctx))
		if w.Code != 200 || w.flushes != 2 || !strings.HasSuffix(w.Body.String(), marker+"\n") {
			t.Fatalf("fMP4: %d %q", w.Code, w.Body)
		}
	}
	select {
	case <-m.Done():
	case <-ctx.Done():
		t.Fatal("retry exhaustion did not stop HLS")
	}
	if starts.Load() != 2 || active.Load() != 0 {
		t.Fatal("unexpected source lifetime")
	}
	assertScratchHLSClean(t, scratch, m.stream.hub)
	get(stale, localHLSTestSession, 404)
}

func TestCameraMediaCancellationFencesBeforeReap(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 8*time.Second)
	defer stop()
	parent, cancel := context.WithCancel(ctx)
	defer cancel()
	opts, scratch := scratchHLSOptions(t)
	stopping, reap := make(chan struct{}), make(chan struct{})
	m, err := StartCameraMedia(parent, 42, func(c context.Context, h *ingest.Hub, g uint64) error {
		if err := h.FeedRemote(g, []byte("publish\n"), nil); err != nil {
			return err
		}
		<-c.Done()
		close(stopping)
		<-reap
		return c.Err()
	}, cameraMediaRetry, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	defer close(reap)
	if err := m.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	h, _ := cameraMediaHandler(t, m)
	w := &cameraStreamRecorder{ResponseRecorder: httptest.NewRecorder(), onFlush: cancel}
	r := localHLSTestRequest(http.MethodGet, cameraMediaStream, localHLSTestSession)
	h.ServeHTTP(w, r.WithContext(ctx))
	if w.flushes != 1 || ctx.Err() != nil {
		t.Fatal("active viewer not fenced")
	}
	select {
	case <-stopping:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for _, path := range []string{cameraMediaStream, cameraMediaPlaylist} {
		w := &cameraStreamRecorder{ResponseRecorder: httptest.NewRecorder()}
		h.ServeHTTP(w, localHLSTestRequest(http.MethodGet, path, localHLSTestSession).WithContext(ctx))
		if w.Code == 200 {
			t.Fatal("served retired media")
		}
	}
	select {
	case <-m.Done():
		t.Fatal("done before runner reap")
	default:
	}
	select {
	case reap <- struct{}{}:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-m.Done():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	m.Close()
	assertScratchHLSClean(t, scratch, m.stream.hub)
}

func TestCameraMediaHLSTerminalExitStopsSource(t *testing.T) {
	opts, scratch := scratchHLSOptions(t)
	reaped := make(chan struct{})
	m, err := StartCameraMedia(t.Context(), 42, func(c context.Context, h *ingest.Hub, g uint64) error {
		// The scratch child rejects this init on every replay.
		if err := h.FeedRemote(g, []byte("fail\n"), nil); err != nil {
			return err
		}
		<-c.Done()
		close(reaped)
		return c.Err()
	}, cameraMediaRetry, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	select {
	case <-m.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("source survived terminal HLS failure")
	}
	select {
	case <-reaped:
	default:
		t.Fatal("source not reaped")
	}
	assertScratchHLSClean(t, scratch, m.stream.hub)
}

func TestCameraMediaStartFailure(t *testing.T) {
	opts, scratch := scratchHLSOptions(t)
	run := func(context.Context, *ingest.Hub, uint64) error {
		t.Error("unexpected source start")
		return errors.New("unexpected")
	}
	for _, binary := range []string{"", "relative", opts.Binary + "-missing"} {
		opts.Binary = binary
		if m, err := StartCameraMedia(t.Context(), 42, run, cameraMediaRetry, opts); err == nil {
			m.Close()
			t.Fatal("accepted invalid binary")
		}
	}
	assertScratchHLSClean(t, scratch)
}
