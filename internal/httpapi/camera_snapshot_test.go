package httpapi

import (
	"bytes"
	"context"
	"errors"
	"image"
	"image/jpeg"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const snapshotPath = "/v1/cams/42/snapshot"
const snapshotFragment = "\x00\x00\x00\x08moof\x00\x00\x00\x09mdatA"

type snapshotRepo struct {
	cameraMediaRepo
	shareErr, accessErr error
	checks              int
}

func (r *snapshotRepo) CheckShareAccess(_ context.Context, id int64, scope store.ShareScope) error {
	if id != 7 || scope != (store.ShareScope{Type: "stream", DeviceType: "cams", DeviceID: 42}) {
		return store.ErrShareNotFound
	}
	return r.shareErr
}

func (r *snapshotRepo) CheckCameraSnapshot(ctx context.Context, p store.Principal, share, id int64) error {
	r.checks++
	if _, ok := ctx.Deadline(); !ok || id != 42 || !(p == (store.Principal{}) && share == 7 || p.UserID == 5 && p.SessionID == 9 && share == 0) {
		return store.ErrForbidden
	}
	return r.accessErr
}

func snapshotFixture(t *testing.T, extract CameraSnapshotExtractor) (*server, *snapshotRepo, *fixtureCameraStream) {
	t.Helper()
	repo := &snapshotRepo{}
	repo.p = store.Principal{UserID: 5, SessionID: 9}
	hub := ingest.New(0, 0)
	if err := hub.FeedRemote(0, []byte("init"), []byte(snapshotFragment)); err != nil {
		t.Fatal(err)
	}
	stream := &fixtureCameraStream{id: 42, follow: true, hub: hub, ctx: t.Context()}
	h, err := NewWithAccountsAndCameraSnapshots("", repo, AuthConfig{ShareSecret: shareAccessTestSecret}, MediaConfig{}, &CameraMedia{stream: stream}, extract)
	if err != nil {
		t.Fatal(err)
	}
	s := h.(*server)
	s.now = func() time.Time { return localHLSTestNow }
	return s, repo, stream
}

func snapshotRequest(s *server, path, auth string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	s.ServeHTTP(w, localHLSTestRequest(http.MethodGet, path, auth))
	return w
}

func snapshotImage(t *testing.T) []byte {
	var b bytes.Buffer
	if err := jpeg.Encode(&b, image.NewGray(image.Rect(0, 0, 2, 2)), nil); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func TestCameraSnapshotAccess(t *testing.T) {
	img := snapshotImage(t)
	share := localHLSTestShare(t, "stream", 42, 1100)
	for _, tc := range []struct {
		name, path, token string
		status            int
		change            func(*snapshotRepo)
	}{
		{"session", snapshotPath + "?url=ignored", localHLSTestSession, 200, nil},
		{"share", snapshotPath + "?token=" + share, "", 200, nil},
		{"missing", snapshotPath, "", 401, nil},
		{"wrong scope", snapshotPath, localHLSTestShare(t, "stream", 43, 1100), 401, nil},
		{"expired share", snapshotPath, localHLSTestShare(t, "stream", 42, 999), 401, nil},
		{"revoked", snapshotPath, share, 401, func(r *snapshotRepo) { r.shareErr = store.ErrShareNotFound }},
		{"disabled for share", snapshotPath, share, 404, func(r *snapshotRepo) { r.accessErr = store.ErrCameraNotFound }},
		{"expired session takes precedence", snapshotPath + "?token=" + share, localHLSTestSession, 401, func(r *snapshotRepo) { r.authErr = store.ErrTokenExpired }},
		{"UA mismatch", snapshotPath, localHLSTestSession, 401, func(r *snapshotRepo) { r.authErr = store.ErrUserAgentMismatch }},
		{"no session ID", snapshotPath, localHLSTestSession, 401, func(r *snapshotRepo) { r.p.SessionID = 0 }},
		{"hidden", snapshotPath, localHLSTestSession, 404, func(r *snapshotRepo) { r.accessErr = store.ErrForbidden }},
		{"cluster", snapshotPath, localHLSTestSession, 503, func(r *snapshotRepo) { r.accessErr = store.ErrCameraStreamClusterEnabled }},
		{"wrong runtime", "/v1/cams/43/snapshot", localHLSTestSession, 404, nil},
		{"invalid ID", "/v1/cams/0/snapshot", localHLSTestSession, 422, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			s, repo, stream := snapshotFixture(t, func(ctx context.Context, in io.Reader, out io.Writer) error {
				called = true
				b, err := io.ReadAll(in)
				if _, ok := ctx.Deadline(); !ok || err != nil || string(b) != "init"+snapshotFragment {
					return errors.New("unexpected input")
				}
				_, err = out.Write(img)
				return err
			})
			if tc.change != nil {
				tc.change(repo)
			}
			w := snapshotRequest(s, tc.path, tc.token)
			if w.Code != tc.status || called != (tc.status == 200) || stream.hub.Viewers() != 0 || !strings.Contains(w.Header().Get("Cache-Control"), "no-store") {
				t.Fatalf("status=%d called=%v headers=%v", w.Code, called, w.Header())
			}
			if tc.status == 200 && (repo.checks != 2 || !bytes.Equal(w.Body.Bytes(), img) || w.Header().Get("Content-Type") != "image/jpeg") {
				t.Fatal("wrong image or authorization count")
			}
		})
	}
}

func TestCameraSnapshotFailure(t *testing.T) {
	img := snapshotImage(t)
	for _, mode := range []string{"corrupt", "oversize", "extract error", "session revoked", "share revoked", "permission revoked", "rollover", "shutdown"} {
		t.Run(mode, func(t *testing.T) {
			var repo *snapshotRepo
			var stream *fixtureCameraStream
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			s, repo, stream := snapshotFixture(t, func(ctx context.Context, in io.Reader, out io.Writer) error {
				switch mode {
				case "corrupt":
					_, _ = out.Write([]byte("secret\xff\xd9"))
					return nil
				case "oversize":
					_, _ = out.Write(make([]byte, cameraSnapshotMaxJPEG+1))
				case "extract error":
					return errors.New("secret")
				case "session revoked":
					repo.authErr = store.ErrTokenInvalid
				case "share revoked":
					repo.shareErr = store.ErrShareNotFound
				case "permission revoked":
					repo.accessErr = store.ErrCameraNotFound
				case "rollover":
					stream.hub.Reset(nil)
				case "shutdown":
					cancel()
				}
				_, _ = out.Write(img)
				return nil
			})
			stream.ctx = ctx
			token := localHLSTestSession
			if mode == "share revoked" {
				token = localHLSTestShare(t, "stream", 42, 1100)
			}
			w := snapshotRequest(s, snapshotPath, token)
			if w.Code < 400 || bytes.Contains(w.Body.Bytes(), img) || strings.Contains(w.Body.String(), "secret") {
				t.Fatalf("unsafe failure %d", w.Code)
			}
		})
	}
}

func TestCameraSnapshotFreshGeneration(t *testing.T) {
	img := snapshotImage(t)
	var input string
	s, repo, stream := snapshotFixture(t, func(ctx context.Context, in io.Reader, out io.Writer) error {
		b, err := io.ReadAll(in)
		if err != nil {
			return err
		}
		input = string(b)
		_, err = out.Write(img)
		return err
	})
	if _, err := NewWithAccountsAndCameraSnapshots("", repo, AuthConfig{}, MediaConfig{}, &CameraMedia{stream: stream}, nil); err == nil {
		t.Fatal("nil extractor accepted")
	}
	if w := snapshotRequest(s, snapshotPath, localHLSTestSession); w.Code != 200 || input != "init"+snapshotFragment {
		t.Fatal("missing first generation")
	}
	gen := stream.hub.Reset(nil)
	input = ""
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	w := httptest.NewRecorder()
	s.ServeHTTP(w, localHLSTestRequest("GET", snapshotPath, localHLSTestSession).WithContext(ctx))
	if w.Code != 500 || input != "" || ctx.Err() != context.DeadlineExceeded {
		t.Fatalf("empty generation returned %d", w.Code)
	}
	if err := stream.hub.FeedRemote(gen, []byte("new"), []byte(snapshotFragment)); err != nil {
		t.Fatal(err)
	}
	if w := snapshotRequest(s, snapshotPath, localHLSTestSession); w.Code != 200 || input != "new"+snapshotFragment {
		t.Fatal("stale generation")
	}
}

func TestCameraSnapshotCancellationAndCapacity(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	s, _, stream := snapshotFixture(t, func(ctx context.Context, in io.Reader, out io.Writer) error {
		close(started)
		<-release
		return ctx.Err()
	})
	defer close(release)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan int, 1)
	go func() {
		w := httptest.NewRecorder()
		s.ServeHTTP(w, localHLSTestRequest("GET", snapshotPath, localHLSTestSession).WithContext(ctx))
		done <- w.Code
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("extractor not started")
	}
	cancel()
	select {
	case status := <-done:
		if status < 400 {
			t.Fatal(status)
		}
	case <-time.After(time.Second):
		t.Fatal("request blocked on decoder")
	}
	if stream.hub.Viewers() != 0 {
		t.Fatal("subscription not closed")
	}
	cameraSnapshotSlots <- struct{}{}
	defer func() { <-cameraSnapshotSlots }()
	if w := snapshotRequest(s, snapshotPath, localHLSTestSession); w.Code != 503 {
		t.Fatalf("decoder slot released before reap: %d", w.Code)
	}
}
