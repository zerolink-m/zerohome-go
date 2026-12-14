package httpapi

import (
	"bytes"
	"context"
	"image/jpeg"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/zerolink-m/zerohome-go/internal/media/recordingsnapshot"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const (
	snapshotFilename = "камера.MP4"
	snapshotBearer   = "Bearer " + recordingTestBearer
)

func snapshotTestServer(t *testing.T, root string) (*server, *recordingFileTestRepo, string) {
	t.Helper()
	now := time.Unix(1000, 0)
	repo := &recordingFileTestRepo{stubSessions: stubSessions{p: store.Principal{UserID: 5, Role: "user"}}, dir: filepath.Join(root, "42")}
	s, err := newServer("test", func() time.Time { return now }, repo)
	if err != nil {
		t.Fatal(err)
	}
	configureRecordingReaders(t, s, root)
	s.authConfig.ShareSecret = shareAccessTestSecret
	claims := jwt.MapClaims{"sha_id": 7, "user_id": 11, "type": "record", "device_type": "cams", "device_id": 42,
		"filename": snapshotFilename, "iat": now.Unix(), "exp": now.Unix() + 100}
	share, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(shareAccessTestSecret))
	if err != nil {
		t.Fatal(err)
	}
	return s, repo, share
}

func callRecordingSnapshot(s *server, method, cameraID, filename, auth, query, byteRange string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, "/v1/cams/"+cameraID+"/recordings/"+url.PathEscape(filename)+"/snapshot"+query, nil)
	r.Header.Set("User-Agent", "fixture-UA")
	r.Header.Set("Authorization", auth)
	r.Header.Set("Range", byteRange)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func TestRecordingSnapshotRouteErrorsAndScope(t *testing.T) {
	root := t.TempDir()
	cam := filepath.Join(root, "42")
	if err := os.Mkdir(cam, 0700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{snapshotFilename, "Камера.MP4", "large.mp4"} {
		if err := os.WriteFile(filepath.Join(cam, name), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Truncate(filepath.Join(cam, "large.mp4"), recordingsnapshot.MaxRecordingBytes+1); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(snapshotFilename, filepath.Join(cam, "link.mp4")); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, auth, camera, filename, query string
		method, code                        string
		status, shareChecks, sharedLookups  int
		dirErr, shareErr                    error
		disabled, wrongDirectory            bool
	}{
		{name: "disabled", auth: snapshotBearer, disabled: true, status: 404},
		{name: "GET only", method: http.MethodPost, auth: snapshotBearer, status: 404},
		{name: "path segment only", filename: "../clip.mp4", auth: snapshotBearer, status: 404},
		{name: "missing auth", status: 401, code: "177"},
		{name: "dashed query session", query: "?token=" + dashShareAccessFixture(recordingTestBearer), status: 500, code: "332"},
		{name: "bad bearer wins", auth: "Bearer invalid", query: "?token=share", status: 401, code: "167"},
		{name: "exact share reaches invalid video", query: "?token=share", status: 500, code: "332", shareChecks: 1, sharedLookups: 1},
		{name: "case variant share denied", filename: "Камера.MP4", query: "?token=share", status: 401, code: "167"},
		{name: "different camera share denied", camera: "43", query: "?token=share", status: 401, code: "167"},
		{name: "revoked share", query: "?token=share", status: 401, code: "167", shareErr: store.ErrShareNotFound, shareChecks: 1},
		{name: "wrong directory even with a valid share", query: "?token=share", wrongDirectory: true, status: 404, code: "215", shareChecks: 1, sharedLookups: 1},
		{name: "hidden camera", auth: snapshotBearer, status: 404, code: "215", dirErr: store.ErrCameraNotFound},
		{name: "cloud camera", auth: snapshotBearer, status: 422, code: "269", dirErr: store.ErrRecordingCloudCamera},
		{name: "unconfigured camera", auth: snapshotBearer, status: 409, code: "389", dirErr: store.ErrRecordingNotConfigured},
		{name: "missing recording", auth: snapshotBearer, filename: "missing.mp4", status: 404, code: "215"},
		{name: "symlink not opened", auth: snapshotBearer, filename: "link.mp4", status: 404, code: "215"},
		{name: "oversize recording", auth: snapshotBearer, filename: "large.mp4", status: 500, code: "332"},
		{name: "seek not a number", auth: snapshotBearer, query: "?at=bad", status: 400, code: "066"},
		{name: "negative seek", auth: snapshotBearer, query: "?at=-1", status: 400, code: "066"},
		{name: "non-finite seek", auth: snapshotBearer, query: "?at=NaN", status: 400, code: "066"},
		{name: "unrepresentable seek", auth: snapshotBearer, query: "?at=1e30", status: 400, code: "066"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, repo, share := snapshotTestServer(t, root)
			repo.dirErr, repo.shareErr = tc.dirErr, tc.shareErr
			if tc.disabled {
				s.recordingRoot = ""
			}
			if tc.wrongDirectory {
				repo.dir = root
			}
			method, camera, filename, query := tc.method, tc.camera, tc.filename, tc.query
			if method == "" {
				method = http.MethodGet
			}
			if camera == "" {
				camera = "42"
			}
			if filename == "" {
				filename = snapshotFilename
			}
			if query == "?token=share" {
				query = "?token=" + url.QueryEscape(dashShareAccessFixture(share))
			}
			w := callRecordingSnapshot(s, method, camera, filename, tc.auth, query, "bytes=0-1")
			if w.Code != tc.status {
				t.Fatalf("got status %d, want %d: %s", w.Code, tc.status, w.Body)
			}
			if tc.code != "" {
				body := checkSessionItemEnvelope(t, w, tc.status, tc.code)
				if w.Header().Get("Cache-Control") != "private, no-store" || w.Header().Get("Content-Range") != "" {
					t.Fatalf("unexpected error headers: %v", w.Header())
				}
				if tc.code == "066" {
					if got := body["error"].(map[string]any)["query"].(map[string]any)["at"]; got == nil {
						t.Fatalf("missing query.at field: %v", body)
					}
				}
			}
			if repo.shareChecks != tc.shareChecks || repo.sharedCameraCalls != tc.sharedLookups {
				t.Fatalf("share checks/lookups = %d/%d, want %d/%d", repo.shareChecks, repo.sharedCameraCalls, tc.shareChecks, tc.sharedLookups)
			}
			if strings.Contains(w.Body.String(), root) || strings.Contains(w.Body.String(), share) {
				t.Fatal("leaked a path or credential")
			}
		})
	}
}

func TestRecordingSnapshotToolUnavailable(t *testing.T) {
	root := t.TempDir()
	s, repo, _ := snapshotTestServer(t, root)
	if err := os.Mkdir(repo.dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo.dir, snapshotFilename), []byte("nonempty fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	missingTools := t.TempDir()
	t.Setenv("PATH", missingTools)
	w := callRecordingSnapshot(s, http.MethodGet, "42", snapshotFilename, snapshotBearer, "", "")
	checkSessionItemEnvelope(t, w, http.StatusInternalServerError, "332")
	if !strings.Contains(w.Body.String(), "Internal server error") || strings.Contains(w.Body.String(), root) || strings.Contains(w.Body.String(), missingTools) {
		t.Fatal("expected a generic tool error without diagnostic paths")
	}
	if len(s.recordingSnapshotSlots) != 0 {
		t.Fatal("failed extraction did not release its slot")
	}
}

func TestRecordingSnapshotWorkLimits(t *testing.T) {
	s, _, _ := snapshotTestServer(t, t.TempDir())
	for i := 0; i < cap(s.recordingSnapshotSlots); i++ {
		s.recordingSnapshotSlots <- struct{}{}
	}
	w := callRecordingSnapshot(s, http.MethodGet, "42", snapshotFilename, snapshotBearer, "", "")
	checkSessionItemEnvelope(t, w, http.StatusServiceUnavailable, "373")

	// Exhaust the endpoint budget directly; the global limiter is separate.
	const capacity = recordingSnapshotPoints / recordingSnapshotCost
	for i := 0; i < capacity; i++ {
		s.recordingSnapshotLimit.take("192.0.2.1", s.now(), capacity, recordingSnapshotPointsRefill/recordingSnapshotCost)
	}
	w = callRecordingSnapshot(s, http.MethodGet, "42", snapshotFilename, snapshotBearer, "", "")
	checkSessionItemEnvelope(t, w, http.StatusTooManyRequests, "321")
	if w.Header().Get("Retry-After") == "" || w.Header().Get("Cursed-Rate-Limit-Limit") != "3000" {
		t.Fatalf("missing endpoint rate-limit headers: %v", w.Header())
	}
}

func TestRecordingSnapshotFFmpeg(t *testing.T) {
	if os.Getenv("ZEROHOME_TEST_FFMPEG") != "1" {
		t.Skip("set ZEROHOME_TEST_FFMPEG=1 to test with local FFmpeg and ffprobe")
	}
	root := t.TempDir()
	s, repo, share := snapshotTestServer(t, root)
	if err := os.Mkdir(repo.dir, 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	clip := filepath.Join(repo.dir, snapshotFilename)
	cmd := exec.CommandContext(ctx, "ffmpeg", "-nostdin", "-v", "error", "-filter_threads", "1", "-filter_complex_threads", "1",
		"-f", "lavfi", "-i", "color=red:s=64x48:r=5:d=1[r];color=blue:s=64x48:r=5:d=1[b];[r][b]concat=n=2:v=1:a=0",
		"-c:v", "mpeg4", "-threads:v", "1", clip)
	cmd.Env = []string{"LC_ALL=C"}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("make synthetic MP4: %v: %s", err, out)
	}
	assertJPEG := func(w *httptest.ResponseRecorder, wantRed bool) {
		t.Helper()
		if w.Code != 200 || w.Header().Get("Content-Type") != "image/jpeg" ||
			w.Header().Get("Cache-Control") != "private, no-store" ||
			w.Header().Get("Content-Length") != strconv.Itoa(w.Body.Len()) {
			t.Fatalf("unexpected response: %d %v", w.Code, w.Header())
		}
		for _, key := range []string{"Accept-Ranges", "Content-Range", "ETag", "Last-Modified", "Content-Disposition"} {
			if w.Header().Get(key) != "" {
				t.Fatalf("unexpected %s header", key)
			}
		}
		img, err := jpeg.Decode(bytes.NewReader(w.Body.Bytes()))
		if err != nil || img.Bounds().Dx() != 64 || img.Bounds().Dy() != 48 {
			t.Fatalf("not the full fixture JPEG: %v", err)
		}
		r, _, b, _ := img.At(32, 24).RGBA()
		if (wantRed && r <= b) || (!wantRed && b <= r) {
			t.Fatalf("unexpected frame color: red=%d blue=%d", r, b)
		}
	}
	// Both satisfiable and unsatisfiable ranges are ignored; at is applied to
	// each request rather than retaining the first frame in a recording cache.
	w := callRecordingSnapshot(s, http.MethodGet, "42", snapshotFilename, snapshotBearer, "", "bytes=0-8")
	assertJPEG(w, false)
	queryShare := "?token=" + url.QueryEscape(dashShareAccessFixture(share))
	w = callRecordingSnapshot(s, http.MethodGet, "42", snapshotFilename, "", queryShare+"&at=9&at=0", "bytes=999999-")
	assertJPEG(w, true)
	w = callRecordingSnapshot(s, http.MethodGet, "42", snapshotFilename, "Bearer "+share, "?at=20", "")
	assertJPEG(w, true)
	repo.shareErr = store.ErrShareNotFound
	w = callRecordingSnapshot(s, http.MethodGet, "42", snapshotFilename, "", queryShare, "")
	checkSessionItemEnvelope(t, w, http.StatusUnauthorized, "167")
	if entries, err := os.ReadDir(repo.dir); err != nil || len(entries) != 1 || entries[0].Name() != snapshotFilename {
		t.Fatalf("unexpected writes in the trusted recording directory: %v, %v", entries, err)
	}
}
