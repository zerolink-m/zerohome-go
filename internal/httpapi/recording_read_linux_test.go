package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

const testRecordingList = "/v1/cams/7/recordings"

type stubRecordingRead struct {
	stubSessions
	dir       string
	err       error
	id        int64
	principal store.Principal
}

func (s *stubRecordingRead) ReadCameraRecordingDirectory(_ context.Context, p store.Principal, id int64) (store.CameraRecordingDirectory, error) {
	s.id, s.principal = id, p
	return store.CameraRecordingDirectory{Path: s.dir}, s.err
}

func callRecordingRead(s *server, r *http.Request) (*httptest.ResponseRecorder, bool) {
	w := httptest.NewRecorder()
	info := requestInfo{id: "recording-test", start: s.now(), overrides: make(http.Header)}
	r = r.WithContext(context.WithValue(r.Context(), requestKey{}, info))
	return w, s.serveRecordingRead(&responseWriter{ResponseWriter: w, info: info, now: s.now}, r)
}

func TestRecordingMetadataAndList(t *testing.T) {
	root := t.TempDir()
	cam := filepath.Join(root, "7")
	if err := os.Mkdir(cam, 0700); err != nil {
		t.Fatal(err)
	}
	for _, v := range []struct {
		name      string
		size      int
		timestamp int64
	}{
		{"older.mp4", 2, 100}, {"Straße.MP4", 2, 300}, {"middle.mp4", 4, 200}, {"ignore.mkv", 5, 400},
	} {
		path := filepath.Join(cam, v.name)
		if err := os.WriteFile(path, []byte(strings.Repeat("X", v.size)), 0600); err != nil {
			t.Fatal(err)
		}
		mtime := time.Unix(v.timestamp, 0)
		if err := os.Chtimes(path, mtime, mtime); err != nil {
			t.Fatal(err)
		}
	}
	repo := &stubRecordingRead{stubSessions: stubSessions{p: store.Principal{UserID: 2}}, dir: cam}
	s, err := newServer("", time.Now, repo)
	if err != nil {
		t.Fatal(err)
	}
	s.recordingRoot = root
	for _, tc := range []struct {
		query, code, order string
		ids                []string
		total              int
	}{
		{"", "000", "desc", []string{"Straße.MP4", "middle.mp4", "older.mp4"}, 3},
		{"?order=asc&limit=1&offset=1", "000", "asc", []string{"middle.mp4"}, 3},
		{"?sort_by=size_bytes&limit=2", "000", "asc", []string{"Straße.MP4", "older.mp4"}, 3},
		{"?sort_by=size_bytes,filename&order=asc,desc", "000", "asc,desc", []string{"older.mp4", "Straße.MP4", "middle.mp4"}, 3},
		{"?from=2_00&to=300", "000", "desc", []string{"Straße.MP4", "middle.mp4"}, 2},
		{"?from=9999999999999999999999999999999", "019", "desc", []string{}, 0},
		{"?search=STRASSE,2&search_column=filename,size_bytes&search_method=starts,exactly", "000", "desc", []string{"Straße.MP4"}, 1},
		{"?search=mp4,older&search_column=filename&search_method=ends,exclude", "000", "desc", []string{"Straße.MP4", "middle.mp4"}, 2},
		{"?offset=3", "019", "desc", []string{}, 3},
	} {
		t.Run(tc.query, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, testRecordingList+tc.query, nil)
			r.Header.Set("Authorization", "Bearer access")
			w, handled := callRecordingRead(s, r)
			if !handled {
				t.Fatal("route fell through")
			}
			data := checkSessionItemEnvelope(t, w, http.StatusOK, tc.code)["data"].(map[string]any)
			got := make([]string, 0)
			for _, v := range data["recordings"].([]any) {
				row := v.(map[string]any)
				got = append(got, row["id"].(string))
				if len(row) != 5 || row["id"] != row["filename"] || row["format"] != "mp4" {
					t.Fatalf("bad metadata: %v", row)
				}
			}
			settings := data["settings"].(map[string]any)
			if !reflect.DeepEqual(got, tc.ids) || settings["order"] != tc.order || settings["total"] != float64(tc.total) || (tc.query == "" && settings["limit"] != float64(25)) {
				t.Fatalf("got %v with settings %v", got, settings)
			}
		})
	}
	r := httptest.NewRequest(http.MethodGet, testRecordingList+"/Stra%C3%9Fe.MP4", nil)
	r.Header.Set("Authorization", "Bearer access")
	r.Header.Set("Range", "bytes=0-1")
	w, handled := callRecordingRead(s, r)
	if !handled || repo.id != 7 || repo.principal != repo.p || repo.gotToken != "access" || w.Header().Get("Cache-Control") != "private, no-store" || w.Header().Get("Content-Range") != "" {
		t.Fatalf("unexpected recording handling: %v %v %s", handled, w.Header(), w.Body)
	}
	row := checkSessionItemEnvelope(t, w, http.StatusOK, "000")["data"].(map[string]any)["recording"].(map[string]any)
	if row["id"] != "Straße.MP4" || row["started_at"] != float64(300) || row["size_bytes"] != float64(2) || strings.Contains(w.Body.String(), cam) {
		t.Fatalf("bad detail response: %s", w.Body)
	}
	// The same existing directory is not a valid data source for camera 8.
	for _, suffix := range []string{"", "/Stra%C3%9Fe.MP4"} {
		r := httptest.NewRequest(http.MethodGet, "/v1/cams/8/recordings"+suffix, nil)
		r.Header.Set("Authorization", "Bearer access")
		w, handled := callRecordingRead(s, r)
		if !handled {
			t.Fatal("recording route not handled")
		}
		checkSessionItemEnvelope(t, w, http.StatusNotFound, "215")
	}
}

func TestRecordingReadRouteAndErrors(t *testing.T) {
	root := t.TempDir()
	for _, tc := range []struct {
		name, method, path, auth string
		disabled                 bool
		status                   int
		code                     string
		repoErr                  error
	}{
		{"unconfigured", "GET", testRecordingList, "", true, 0, "", nil},
		{"no writes", "POST", testRecordingList, "Bearer access", false, 0, "", nil},
		{"no bytes", "GET", testRecordingList + "/x.mp4/file", "Bearer access", false, 0, "", nil},
		{"no snapshots", "GET", testRecordingList + "/x.mp4/snapshot", "Bearer access", false, 0, "", nil},
		{"encoded slash", "GET", testRecordingList + "/..%2Fx.mp4", "Bearer access", false, 0, "", nil},
		{"no query-token auth", "GET", testRecordingList + "?token=share", "", false, 401, "177", nil},
		{"hidden camera", "GET", testRecordingList, "Bearer access", false, 404, "215", store.ErrCameraNotFound},
		{"cloud rejection", "GET", testRecordingList, "Bearer access", false, 422, "269", store.ErrRecordingCloudCamera},
		{"not configured", "GET", testRecordingList, "Bearer access", false, 409, "389", store.ErrRecordingNotConfigured},
		{"invalid time bound", "GET", testRecordingList + "?to=3.5", "Bearer access", false, 400, "066", nil},
		{"invalid limit", "GET", testRecordingList + "?limit=256", "Bearer access", false, 400, "158", nil},
		{"invalid id", "GET", testRecordingList + "/..%5Cx.mp4", "Bearer access", false, 404, "215", nil},
		{"missing recording", "GET", testRecordingList + "/x.mp4", "Bearer access", false, 404, "215", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &stubRecordingRead{stubSessions: stubSessions{p: store.Principal{UserID: 2}}, dir: filepath.Join(root, "7"), err: tc.repoErr}
			s, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			if !tc.disabled {
				s.recordingRoot = root
			}
			r := httptest.NewRequest(tc.method, tc.path, nil)
			if tc.auth != "" {
				r.Header.Set("Authorization", tc.auth)
			}
			w, handled := callRecordingRead(s, r)
			if handled != (tc.status != 0) {
				t.Fatalf("handled %v", handled)
			}
			if handled {
				checkSessionItemEnvelope(t, w, tc.status, tc.code)
			}
			if tc.auth == "" && repo.id != 0 {
				t.Fatal("camera lookup before authentication")
			}
		})
	}
}

func TestRecordingReadSharesCameraReadBudget(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	repo := &stubRecordingRead{stubSessions: stubSessions{p: store.Principal{UserID: 2}}}
	s, err := newServer("", func() time.Time { return now }, repo)
	if err != nil {
		t.Fatal(err)
	}
	s.recordingRoot = t.TempDir()
	repo.dir = s.recordingRoot
	for i := 0; i < 60; i++ {
		s.cameraReadLimit.take("192.0.2.1", now, 60, 1)
	}
	for _, path := range []string{testRecordingList, testRecordingList + "/x.mp4"} {
		r := httptest.NewRequest(http.MethodGet, path, nil)
		r.RemoteAddr = "192.0.2.1:1234"
		w, handled := callRecordingRead(s, r)
		if !handled || w.Header().Get("Retry-After") == "" || w.Header().Get("Cursed-Rate-Limit-Limit") != "60" || repo.id != 0 {
			t.Fatalf("rate limiter did not run before lookup: %v %s", w.Header(), w.Body)
		}
		checkSessionItemEnvelope(t, w, 429, "321")
	}
}
