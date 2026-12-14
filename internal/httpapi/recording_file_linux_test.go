package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type recordingFileTestRepo struct {
	stubSessions
	dir                                                       string
	dirErr, shareErr                                          error
	sessionCalls, cameraCalls, shareChecks, sharedCameraCalls int
	principal                                                 store.Principal
}

const recordingTestBearer = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func (s *recordingFileTestRepo) AuthenticateRequest(_ context.Context, token, ua string, _ time.Time) (store.Principal, error) {
	s.sessionCalls++
	if token != recordingTestBearer {
		return store.Principal{}, store.ErrTokenInvalid
	}
	if ua != "fixture-UA" {
		return store.Principal{}, store.ErrUserAgentMismatch
	}
	return s.p, s.authErr
}

func (s *recordingFileTestRepo) ReadCameraRecordingDirectory(_ context.Context, p store.Principal, _ int64) (store.CameraRecordingDirectory, error) {
	s.cameraCalls++
	s.principal = p
	return store.CameraRecordingDirectory{Path: s.dir}, s.dirErr
}

func (s *recordingFileTestRepo) CheckShareAccess(_ context.Context, shareID int64, scope store.ShareScope) error {
	s.shareChecks++
	if shareID != 7 || scope != (store.ShareScope{Type: "record", DeviceType: "cams", DeviceID: 42, Filename: "камера.MP4"}) {
		return store.ErrShareNotFound
	}
	return s.shareErr
}

func (s *recordingFileTestRepo) ReadSharedCameraRecordingDirectory(_ context.Context, id int64) (store.CameraRecordingDirectory, error) {
	s.sharedCameraCalls++
	if id != 42 {
		return store.CameraRecordingDirectory{}, store.ErrCameraNotFound
	}
	return store.CameraRecordingDirectory{Path: s.dir}, s.dirErr
}

func TestRecordingFileAccess(t *testing.T) {
	root := t.TempDir()
	cam := filepath.Join(root, "42")
	if err := os.Mkdir(cam, 0700); err != nil {
		t.Fatal(err)
	}
	const name, data = "камера.MP4", "0123456789"
	other := filepath.Join(root, "43")
	if err := os.Mkdir(other, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(other, name), []byte("other camera data"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cam, name), []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cam, "Камера.MP4"), []byte("not shared"), 0600); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1000, 0)
	makeShare := func(kind, filename string, expiry int64) string {
		t.Helper()
		claims := jwt.MapClaims{"sha_id": 7, "user_id": 11, "type": kind, "device_type": "cams", "device_id": 42, "iat": now.Unix(), "exp": expiry}
		if filename != "" {
			claims["filename"] = filename
		}
		raw, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(shareAccessTestSecret))
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	share := makeShare("record", name, 1100)
	queryShare := "?token=" + url.QueryEscape(dashShareAccessFixture(share))
	querySession := "?token=" + url.QueryEscape(dashShareAccessFixture(recordingTestBearer))
	const headerSession = "Bearer " + recordingTestBearer
	for _, tc := range []struct {
		name, auth, query, filename, id, byteRange, wantBody string
		ifRange                                              string
		shareErr, dirErr                                     error
		status, sessions, cameras, checks, shared            int
		noRoot, otherDirectory                               bool
	}{
		{name: "disabled", noRoot: true, auth: headerSession, status: 404},
		{name: "missing credential", status: 401},
		{name: "session header", auth: headerSession, status: 200, sessions: 1, cameras: 1, wantBody: data},
		{name: "dashed session query", query: querySession, status: 200, sessions: 1, cameras: 1, wantBody: data},
		{name: "share header", auth: "Bearer " + share, status: 200, checks: 1, shared: 1, wantBody: data},
		{name: "dashed share query with range", query: queryShare, byteRange: "bytes=2-4", status: 206, checks: 1, shared: 1, wantBody: "234"},
		{name: "valid header wins", auth: headerSession, query: queryShare, status: 200, sessions: 1, cameras: 1, wantBody: data},
		{name: "bad bearer does not fall back", auth: "Bearer invalid", query: queryShare, status: 401},
		{name: "non-bearer permits query", auth: "Basic invalid", query: queryShare, status: 200, checks: 1, shared: 1, wantBody: data},
		{name: "expired share", auth: "Bearer " + makeShare("record", name, 1000), status: 401},
		{name: "stream share denied", auth: "Bearer " + makeShare("stream", "", 1100), status: 401},
		{name: "wrong camera", id: "43", query: queryShare, status: 401},
		{name: "filename must exactly match", filename: "Камера.MP4", query: queryShare, status: 401},
		{name: "revoked share", query: queryShare, shareErr: store.ErrShareNotFound, status: 401, checks: 1},
		{name: "unauthorized session", auth: headerSession, dirErr: store.ErrCameraNotFound, status: 404, sessions: 1, cameras: 1},
		{name: "session cannot read another camera directory", auth: headerSession, otherDirectory: true, status: 404, sessions: 1, cameras: 1},
		{name: "share cannot read another camera directory", auth: "Bearer " + share, otherDirectory: true, status: 404, checks: 1, shared: 1},
		{name: "configured directory required", auth: headerSession, dirErr: store.ErrRecordingNotConfigured, status: 409, sessions: 1, cameras: 1},
		{name: "missing file", auth: headerSession, filename: "not-found.mp4", status: 404, sessions: 1, cameras: 1},
		{name: "unsatisfiable range", auth: headerSession, byteRange: "bytes=50-", status: 416, sessions: 1, cameras: 1},
		{name: "stale If-Range", auth: headerSession, byteRange: "bytes=2-4", ifRange: `"stale"`, status: 200, sessions: 1, cameras: 1, wantBody: data},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := store.Principal{UserID: 5, Role: "user"}
			dir := cam
			if tc.otherDirectory {
				dir = other
			}
			repo := &recordingFileTestRepo{stubSessions: stubSessions{p: p}, dir: dir, dirErr: tc.dirErr, shareErr: tc.shareErr}
			s, err := newServer("test", func() time.Time { return now }, repo)
			if err != nil {
				t.Fatal(err)
			}
			s.authConfig.ShareSecret = shareAccessTestSecret
			if !tc.noRoot {
				configureRecordingReaders(t, s, root)
			}
			id, filename := tc.id, tc.filename
			if id == "" {
				id = "42"
			}
			if filename == "" {
				filename = name
			}
			r := httptest.NewRequest(http.MethodGet, "/v1/cams/"+id+"/recordings/"+url.PathEscape(filename)+"/file"+tc.query, nil)
			r.Header.Set("User-Agent", "fixture-UA")
			r.Header.Set("Authorization", tc.auth)
			if tc.byteRange != "" {
				r.Header.Set("Range", tc.byteRange)
			}
			if tc.ifRange != "" {
				r.Header.Set("If-Range", tc.ifRange)
			}
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			if w.Code != tc.status || (tc.wantBody != "" && w.Body.String() != tc.wantBody) {
				t.Fatalf("response = %d, %q", w.Code, w.Body.String())
			}
			if repo.sessionCalls != tc.sessions || repo.cameraCalls != tc.cameras || repo.shareChecks != tc.checks || repo.sharedCameraCalls != tc.shared {
				t.Fatalf("repo call counts = %d, %d, %d, %d", repo.sessionCalls, repo.cameraCalls, repo.shareChecks, repo.sharedCameraCalls)
			}
			if tc.cameras != 0 && repo.principal != p {
				t.Fatalf("directory lookup used %v, want %v", repo.principal, p)
			}
			if !tc.noRoot && w.Header().Get("Cache-Control") != "private, no-store" {
				t.Fatal("response not private")
			}
			if tc.wantBody != "" {
				if w.Header().Get("Content-Type") != "video/mp4" || w.Header().Get("Accept-Ranges") != "bytes" || w.Header().Get("ETag") == "" || w.Header().Get("Last-Modified") == "" || !strings.HasPrefix(w.Header().Get("Content-Disposition"), "attachment; filename*=") {
					t.Fatalf("invalid file headers: %v", w.Header())
				}
			}
			if tc.status == 206 && w.Header().Get("Content-Range") != "bytes 2-4/10" {
				t.Fatalf("invalid range headers: %v", w.Header())
			}
		})
	}
}
