package httpapi

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type stubCameraStream struct {
	stubSessions
	source    store.CameraStreamSource
	sourceErr error
	gotID     int64
	gotP      store.Principal
	deadline  time.Time
}

func (s *stubCameraStream) ReadCameraStreamSource(ctx context.Context, p store.Principal, id int64) (store.CameraStreamSource, error) {
	s.gotID, s.gotP = id, p
	s.deadline, _ = ctx.Deadline()
	return s.source, s.sourceErr
}

type cameraStreamRecorder struct {
	*httptest.ResponseRecorder
	writeDeadlines []time.Time
	flushes        int
	onFlush        func()
}

func (w *cameraStreamRecorder) SetWriteDeadline(d time.Time) error {
	w.writeDeadlines = append(w.writeDeadlines, d)
	return nil
}

func (w *cameraStreamRecorder) Flush() {
	w.flushes++
	w.ResponseRecorder.Flush()
	if w.onFlush != nil {
		w.onFlush()
	}
}

// Exercise the handler in isolation without mounting it in the server router.
func testServeCameraStream(s *server, w http.ResponseWriter, r *http.Request) bool {
	info := requestInfo{id: "test", start: s.now(), overrides: make(http.Header)}
	r = r.WithContext(context.WithValue(r.Context(), requestKey{}, info))
	return s.serveCameraStream(&responseWriter{ResponseWriter: w, info: info, now: s.now}, r)
}

func newTestCameraStream(t *testing.T, repo *stubCameraStream, run ingest.Runner) *server {
	t.Helper()
	s, err := newServer("", time.Now, repo)
	if err != nil {
		t.Fatal(err)
	}
	if run != nil {
		m := ingest.NewManager(run, 1, 0)
		s.streamManager = m
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := m.Shutdown(ctx); err != nil {
				t.Error(err)
			}
		})
	}
	return s
}

const testCameraStreamPath = "/v1/cams/7/stream"

func TestCameraStreamUnavailable(t *testing.T) {
	for _, tc := range []struct {
		name, method, path, auth string
		unmounted                bool
		authErr, sourceErr       error
		status                   int
		lookup                   bool
	}{
		{name: "disabled", method: "GET", path: testCameraStreamPath, unmounted: true},
		{name: "not GET", method: "HEAD", path: testCameraStreamPath},
		{name: "not one ID", method: "GET", path: "/v1/cams/7/8/stream"},
		{name: "query credential is not a bearer", method: "GET", path: testCameraStreamPath + "?token=secret", status: 401},
		{name: "invalid bearer", method: "GET", path: testCameraStreamPath, auth: "Bearer example", authErr: store.ErrTokenInvalid, status: 401},
		{name: "nonpositive ID", method: "GET", path: "/v1/cams/0/stream", auth: "Bearer example", status: 422},
		{name: "not eligible", method: "GET", path: testCameraStreamPath, auth: "Bearer example", sourceErr: store.ErrCameraNotFound, status: 404, lookup: true},
		{name: "cluster is enabled", method: "GET", path: testCameraStreamPath, auth: "Bearer example", sourceErr: store.ErrCameraStreamClusterEnabled, status: 503, lookup: true},
		{name: "lookup failure is redacted", method: "GET", path: testCameraStreamPath, auth: "Bearer example", sourceErr: errors.New("rtsp://secret@camera.invalid/"), status: 503, lookup: true},
		{name: "stored full URL rejected", method: "GET", path: testCameraStreamPath, auth: "Bearer example", status: 503, lookup: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started := make(chan struct{}, 1)
			run := func(context.Context, *ingest.Hub, uint64, string) error {
				started <- struct{}{}
				return errors.New("unexpected stream startup")
			}
			if tc.unmounted {
				run = nil
			}
			p := store.Principal{UserID: 2, Role: "user"}
			repo := &stubCameraStream{stubSessions: stubSessions{p: p, authErr: tc.authErr}, sourceErr: tc.sourceErr,
				source: store.CameraStreamSource{Address: "rtsp://secret@camera.invalid/", Port: 554}}
			s := newTestCameraStream(t, repo, run)
			r := httptest.NewRequest(tc.method, tc.path, nil)
			r.Header.Set("Authorization", tc.auth)
			w := &cameraStreamRecorder{ResponseRecorder: httptest.NewRecorder()}
			if served := testServeCameraStream(s, w, r); served != (tc.status != 0) {
				t.Fatalf("served = %t", served)
			}
			if (repo.gotID != 0) != tc.lookup || tc.lookup && (repo.gotID != 7 || repo.gotP != p) {
				t.Fatalf("unexpected source lookup for ID %d: %+v", repo.gotID, repo.gotP)
			}
			if tc.status != 0 && (w.Code != tc.status || w.Header().Get("Cache-Control") != "private, no-store" ||
				strings.Contains(w.Body.String(), "secret") || strings.Contains(w.Body.String(), "rtsp://") || w.flushes != 0) {
				t.Fatalf("unexpected status/headers/body: %d %v %s", w.Code, w.Header(), w.Body)
			}
			select {
			case <-started:
				t.Fatal("ingest ran without an eligible camera")
			default:
			}
		})
	}
}

func TestCameraStreamMedia(t *testing.T) {
	box := func(kind, payload string) []byte {
		b := make([]byte, 8, 8+len(payload))
		binary.BigEndian.PutUint32(b, uint32(8+len(payload)))
		copy(b[4:], kind)
		return append(b, payload...)
	}
	media := bytes.Join([][]byte{box("ftyp", ""), box("moof", ""), box("mdat", "frame")}, nil)
	for _, name := range []string{"complete then failed", "failure before initial segment", "cancel while streaming"} {
		t.Run(name, func(t *testing.T) {
			p := store.Principal{UserID: 2, Role: "user"}
			repo := &stubCameraStream{stubSessions: stubSessions{p: p}, source: store.CameraStreamSource{
				Address: "192.0.2.10", Port: 554, Path: "/live?token=private", Username: "user", Password: "secret/word",
			}}
			started := make(chan bool, 1)
			exited := make(chan struct{})
			s := newTestCameraStream(t, repo, func(ctx context.Context, hub *ingest.Hub, generation uint64, source string) error {
				defer close(exited)
				started <- source == "rtsp://user:secret%2Fword@192.0.2.10:554/live?token=private"
				if name != "failure before initial segment" {
					if err := hub.Feed(generation, media); err != nil {
						return err
					}
				}
				if name == "cancel while streaming" {
					<-ctx.Done()
				}
				return errors.New(source) // Verify that even an unsafe runner error stays private.
			})
			r := httptest.NewRequest("GET", testCameraStreamPath, nil)
			r.Header.Set("Authorization", "Bearer example")
			ctx, cancel := context.WithCancel(r.Context())
			defer cancel()
			w := &cameraStreamRecorder{ResponseRecorder: httptest.NewRecorder()}
			if name == "cancel while streaming" {
				w.onFlush = cancel
			}
			start := time.Now()
			if !testServeCameraStream(s, w, r.WithContext(ctx)) {
				t.Fatal("stream not handled")
			}
			select {
			case match := <-started:
				if !match {
					t.Fatal("RTSP source was not assembled from the stored fields")
				}
			default:
				t.Fatal("ingest was not called")
			}
			if d := repo.deadline.Sub(start); d <= 0 || d > cameraStreamStartTimeout+time.Second {
				t.Fatalf("source lookup deadline was not bounded: %v", d)
			}
			if len(w.writeDeadlines) == 0 || w.writeDeadlines[0].Sub(start) > cameraStreamStartTimeout+cameraStreamWriteTimeout+time.Second {
				t.Fatal("initial write deadline was not bounded")
			}
			if name == "failure before initial segment" {
				if w.Code != 502 || strings.Contains(w.Body.String(), "secret") || strings.Contains(w.Body.String(), "rtsp://") {
					t.Fatalf("unexpected startup failure: %d %s", w.Code, w.Body)
				}
				return
			}
			want, flushes := media, 2
			if name == "cancel while streaming" {
				want, flushes = media[:8], 1
			}
			if w.Code != 200 || w.Header().Get("Content-Type") != "video/mp4" || w.Header().Get("Cache-Control") != "private, no-store" ||
				w.Header().Get("Cursed-Code") != "017" || w.Header().Get("Content-Length") != "" ||
				w.flushes != flushes || !bytes.Equal(w.Body.Bytes(), want) {
				t.Fatalf("unexpected stream response: %d %v, %d flushes, %d bytes", w.Code, w.Header(), w.flushes, w.Body.Len())
			}
			if len(w.writeDeadlines) != 1+2*flushes {
				t.Fatalf("expected each flush to have its own write deadline: %v", w.writeDeadlines)
			}
			select {
			case <-exited:
			case <-time.After(time.Second):
				t.Fatal("viewer was not closed when request ended")
			}
		})
	}
}
