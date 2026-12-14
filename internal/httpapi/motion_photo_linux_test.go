package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/motionstore"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type stubMotionPhoto struct {
	accountRepository
	stubMotionReads
	ref store.MotionPhotoReference
	err error
	id  int64
	p   store.Principal
}

func (s *stubMotionPhoto) ReadMotionPhotoReference(_ context.Context, p store.Principal, id int64) (store.MotionPhotoReference, error) {
	s.id, s.p = id, p
	return s.ref, s.err
}

func TestMotionPhotoRateLimit(t *testing.T) {
	now := time.Unix(100_000, 0)
	repo := &stubMotionPhoto{stubMotionReads: stubMotionReads{stubSessions: stubSessions{p: store.Principal{UserID: 1}}}, err: store.ErrMotionEventNotFound}
	s, err := newServer("", func() time.Time { return now }, repo)
	if err != nil {
		t.Fatal(err)
	}
	local, err := motionstore.Open(t.TempDir(), 32)
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()
	s.motionPhotoStore = local
	get := func(path string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodGet, path, nil)
		r.Header.Set("Authorization", "Bearer example")
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		return w
	}
	const path = "/v1/motion_events/10/photo"
	for range 100 {
		if w := get(path); w.Code != 404 {
			t.Fatalf("unexpected pre-exhaustion status: %d %s", w.Code, w.Body)
		}
	}
	repo.id = 0
	if w := get(path); w.Code != 429 || repo.id != 0 || w.Header().Get("Retry-After") == "" {
		t.Fatalf("photo limit did not prevent repository access: %d %s", w.Code, w.Body)
	}
	if w := get("/v1/motion_events/10"); w.Code != 200 {
		t.Fatalf("photo limit affected metadata budget: %d %s", w.Code, w.Body)
	}
	now = now.Add(time.Second)
	if w := get(path); w.Code != 404 || repo.id != 10 {
		t.Fatalf("photo limit did not refill: %d %s", w.Code, w.Body)
	}
}

func TestMotionPhotoRoute(t *testing.T) {
	const path = "/v1/motion_events/10/photo"
	object := []byte("\xff\xd8object-fixture")
	legacy := []byte("\xff\xd8legacy-fixture")
	root := t.TempDir()
	local, err := motionstore.Open(root, 32)
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()
	for key, data := range map[string][]byte{
		"motion/3/internal-key.jpg": object,
		"motion/4/internal-key.jpg": object,
		"motion/3/text.jpg":         []byte("not a JPEG"),
		"motion/3/empty.jpg":        {},
	} {
		if err := local.Put(key, data); err != nil {
			t.Fatal(err)
		}
	}
	write := func(rel string, data []byte) {
		t.Helper()
		name := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(name), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(name, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("3/fixture.jpg", legacy)
	write("motion/3/huge.jpg", append(object, bytes.Repeat([]byte{0}, 32)...))
	write("3/huge.jpg", append(legacy, bytes.Repeat([]byte{0}, 32)...))
	for name, target := range map[string]string{
		"motion/3/link.jpg": "../4/internal-key.jpg",
		"3/link.jpg":        "../motion/4/internal-key.jpg",
		"5":                 "3",
		"motion/5":          "4",
	} {
		if err := os.Symlink(target, filepath.Join(root, name)); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name, method, path, key, filename, rangeHeader, code string
		status                                               int
		cameraID                                             int64
		repoErr                                              error
		want                                                 []byte
		noAuth, noLocal, noLegacy, noRead                    bool
	}{
		{name: "object", key: "motion/3/internal-key.jpg", status: 200, want: object},
		{name: "object ignores range", key: "motion/3/internal-key.jpg", rangeHeader: "bytes=0-1", status: 200, want: object},
		{name: "object masks unsafe filename", key: "motion/3/internal-key.jpg", filename: `C:\private\test-secret.jpg`, status: 200, want: object},
		{name: "legacy", status: 200, want: legacy},
		{name: "legacy only opt-in", noLocal: true, status: 200, want: legacy},
		{name: "legacy range", rangeHeader: "bytes=0-1", status: 206, want: legacy[:2]},
		{name: "legacy no root", noLegacy: true, status: 404, code: "215"},
		{name: "key no store", noLocal: true, key: "motion/3/internal-key.jpg", status: 404, code: "215"},
		{name: "no store", noLocal: true, noLegacy: true, status: 404, code: "217", noRead: true},
		{name: "no fallback on missing key", key: "motion/3/test-secret.jpg", status: 404, code: "215"},
		{name: "no fallback on malformed key", key: "https://bucket.test/test-secret.jpg", status: 404, code: "215"},
		{name: "cross-camera key", key: "motion/4/internal-key.jpg", status: 404, code: "215"},
		{name: "key symlink", key: "motion/3/link.jpg", status: 404, code: "215"},
		{name: "key parent symlink", cameraID: 5, key: "motion/5/internal-key.jpg", status: 404, code: "215"},
		{name: "legacy symlink", filename: "link.jpg", status: 404, code: "215"},
		{name: "legacy parent symlink", cameraID: 5, status: 404, code: "215"},
		{name: "unsafe legacy basename", filename: "../3/fixture.jpg", status: 404, code: "215"},
		{name: "oversize object", key: "motion/3/huge.jpg", status: 404, code: "215"},
		{name: "oversize legacy", filename: "huge.jpg", status: 404, code: "215"},
		{name: "empty object", key: "motion/3/empty.jpg", status: 404, code: "215"},
		{name: "not JPEG", key: "motion/3/text.jpg", status: 404, code: "215"},
		{name: "denied despite existing photo", key: "motion/3/internal-key.jpg", repoErr: store.ErrForbidden, status: 403, code: "189"},
		{name: "missing event", repoErr: store.ErrMotionEventNotFound, status: 404, code: "215"},
		{name: "orphan event", repoErr: store.ErrCameraNotFound, status: 404, code: "215"},
		{name: "redacted internal error", repoErr: errors.New("test-secret"), status: 500, code: "332"},
		{name: "invalid id", path: "/v1/motion_events/bad/photo", status: 422, code: "269", noRead: true},
		{name: "invalid path", path: "/v1/motion_events/10/extra/photo", status: 404, code: "217", noRead: true},
		{name: "query credential is not accepted", path: path + "?token=example", noAuth: true, status: 401, code: "177", noRead: true},
		{name: "POST not enabled", method: http.MethodPost, status: 404, code: "217", noRead: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := store.Principal{UserID: 2, Role: "user"}
			camID := tc.cameraID
			if camID == 0 {
				camID = 3
			}
			filename := tc.filename
			if filename == "" {
				filename = "fixture.jpg"
			}
			repo := &stubMotionPhoto{accountRepository: &stubAccounts{}, stubMotionReads: stubMotionReads{stubSessions: stubSessions{p: p}},
				ref: store.MotionPhotoReference{CameraID: camID, Filename: filename, Key: tc.key}, err: tc.repoErr}
			media := MediaConfig{}
			if !tc.noLocal {
				media.MotionPhotoStore = local
			}
			if !tc.noLegacy {
				media.MotionPhotoLegacyStore = local
			}
			s, err := NewWithAccountsAndMedia("", repo, AuthConfig{}, media)
			if err != nil {
				t.Fatal(err)
			}
			target := tc.path
			if target == "" {
				target = path
			}
			r := httptest.NewRequest(tc.method, target, nil)
			if !tc.noAuth {
				r.Header.Set("Authorization", "Bearer example")
			}
			if tc.rangeHeader != "" {
				r.Header.Set("Range", tc.rangeHeader)
			}
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			if w.Code != tc.status {
				t.Fatalf("status=%d, want %d; body=%s", w.Code, tc.status, w.Body)
			}
			if !tc.noRead && (repo.id != 10 || repo.p.UserID != p.UserID || repo.p.Role != p.Role) || tc.noRead && repo.id != 0 {
				t.Fatalf("unexpected repository lookup: event=%d principal=%+v", repo.id, repo.p)
			}
			if tc.code != "217" && w.Header().Get("Cache-Control") != "private, no-store" {
				t.Fatalf("missing private cache policy: %v", w.Header())
			}
			if tc.want != nil {
				if tc.filename != "" {
					filename = "photo.jpg"
				}
				if !bytes.Equal(w.Body.Bytes(), tc.want) || w.Header().Get("Content-Type") != "image/jpeg" ||
					w.Header().Get("Content-Disposition") != `attachment; filename="`+filename+`"` {
					t.Fatalf("bad photo response: %q, %v", w.Body.Bytes(), w.Header())
				}
				if (tc.key == "") != (w.Header().Get("Accept-Ranges") == "bytes") ||
					(tc.status == 206 && w.Header().Get("Content-Range") != "bytes 0-1/16") {
					t.Fatalf("unexpected range headers: %v", w.Header())
				}
				return
			}
			var envelope struct{ Code string }
			if err := json.Unmarshal(w.Body.Bytes(), &envelope); err != nil || envelope.Code != tc.code {
				t.Fatalf("bad error envelope: %s (%v)", w.Body, err)
			}
			if strings.Contains(w.Body.String(), "test-secret") || strings.Contains(w.Body.String(), root) || w.Header().Get("Content-Disposition") != "" {
				t.Fatalf("storage detail leaked: %v %s", w.Header(), w.Body)
			}
		})
	}
}

type motionPhotoTransport func(*http.Request) (*http.Response, error)

func (f motionPhotoTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestMotionPhotoS3ClientCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	called := false
	transport := motionPhotoTransport(func(r *http.Request) (*http.Response, error) {
		called = true
		cancel()
		if !errors.Is(r.Context().Err(), context.Canceled) {
			t.Error("client disconnect did not cancel S3 request")
		}
		return nil, context.Canceled
	})
	remote, err := motionstore.OpenS3("https://storage.invalid", "photos", "fixture", "secret", "", 32, transport)
	if err != nil {
		t.Fatal(err)
	}
	repo := &stubMotionPhoto{
		accountRepository: &stubAccounts{},
		stubMotionReads:   stubMotionReads{stubSessions: stubSessions{p: store.Principal{UserID: 2}}},
		ref:               store.MotionPhotoReference{CameraID: 3, Key: "motion/3/object.jpg"},
	}
	h, err := NewWithAccountsAndMedia("", repo, AuthConfig{}, MediaConfig{MotionPhotoStore: remote})
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/motion_events/10/photo", nil)
	r.Header.Set("Authorization", "Bearer example")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if !called || w.Code == http.StatusOK {
		t.Fatalf("called=%v status=%d", called, w.Code)
	}
}

func TestMotionPhotoScopedS3(t *testing.T) {
	const data = "\xff\xd8fixture"
	requests := 0
	transport := motionPhotoTransport(func(r *http.Request) (*http.Response, error) {
		requests++
		if r.Method != "GET" || r.URL.String() != "https://storage.invalid/photos/motion/3/object.jpg" || r.Header.Get("Authorization") == "" {
			t.Fatal("unexpected storage request")
		}
		return &http.Response{StatusCode: 200, ContentLength: int64(len(data)), Body: io.NopCloser(strings.NewReader(data))}, nil
	})
	remote, err := motionstore.OpenS3("https://storage.invalid", "photos", "fixture", "secret", "", 32, transport)
	if err != nil {
		t.Fatal(err)
	}
	repo := &stubMotionPhoto{
		accountRepository: &stubAccounts{},
		stubMotionReads:   stubMotionReads{stubSessions: stubSessions{p: store.Principal{UserID: 2}}},
		ref:               store.MotionPhotoReference{CameraID: 3, Filename: "safe.jpg", Key: "motion/3/object.jpg"},
	}
	handler, err := NewWithAccountsAndMedia("", repo, AuthConfig{}, MediaConfig{MotionPhotoStore: remote})
	if err != nil {
		t.Fatal(err)
	}
	get := func(status, calls int) {
		t.Helper()
		r := httptest.NewRequest("GET", "/v1/motion_events/10/photo?provider=local&root=/tmp&key=motion/4/other.jpg&filename=other.jpg", nil)
		r.Header.Set("Authorization", "Bearer example")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != status || requests != calls {
			t.Fatalf("status %d requests %d", w.Code, requests)
		}
		if status == 200 && (w.Body.String() != data || w.Header().Get("Content-Disposition") != `attachment; filename="safe.jpg"`) {
			t.Fatal("unexpected object response")
		}
	}
	repo.err = store.ErrForbidden
	get(403, 0)
	repo.err = nil
	get(200, 1)
	repo.ref.Key = "motion/4/object.jpg"
	get(404, 1)
	repo.ref.Key = ""
	get(404, 1)
}
