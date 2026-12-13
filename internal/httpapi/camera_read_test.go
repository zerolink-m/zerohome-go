package httpapi

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

type stubCameraReads struct {
	stubSessions
	single, list bool
	q            store.RuntimeQuery
}

func testCameraMetadata(id int64) store.CameraMetadata {
	controlCredential := "control-credential"
	address := "user:inline-secret@example.test"
	return store.CameraMetadata{ID: id, Owner: 1, Name: "test", Address: &address, Path: "/test?token=inline-secret",
		CameraOwnerMetadata: &store.CameraOwnerMetadata{
			Username: "stream-credential", Password: "stream-secret", ControlPassword: &controlCredential,
			RecordMetadata: json.RawMessage(`{"local":{"path":"/secret/recordings"}}`),
		}}
}

func (s *stubCameraReads) ReadCameraMetadata(_ context.Context, _ store.Principal, id int64) (store.CameraMetadata, error) {
	s.single = true
	if id != 3 {
		return store.CameraMetadata{}, store.ErrCameraNotFound
	}
	return testCameraMetadata(id), nil
}

func (s *stubCameraReads) ListCameraMetadata(_ context.Context, _ store.Principal, q store.RuntimeQuery) ([]store.CameraMetadata, int, error) {
	s.list, s.q = true, q
	if q.Offset >= 1 {
		return nil, 1, nil
	}
	return []store.CameraMetadata{testCameraMetadata(3)}, 1, nil
}

func (s *stubCameraReads) ReadCameraMetadataBulk(_ context.Context, _ store.Principal, ids []int64) ([]store.CameraMetadata, error) {
	var rows []store.CameraMetadata
	for _, id := range ids {
		if id != 3 && id != 5 {
			return nil, store.ErrCameraNotFound
		}
		rows = append(rows, testCameraMetadata(id))
	}
	return rows, nil
}

func TestCameraBulk(t *testing.T) {
	repo := &stubCameraReads{stubSessions: stubSessions{p: store.Principal{UserID: 2, Role: "user"}}}
	h, err := newServer("", time.Now, repo)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		ids    string
		status int
	}{{"5,3,5", 200}, {"5,7", 404}, {"5.bad", 422}} {
		r := httptest.NewRequest("GET", "/v1/cams/bulk/"+tc.ids, nil)
		r.Header.Set("Authorization", "Bearer example")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		var envelope struct {
			Data struct{ Cams []store.CameraMetadata }
		}
		if err := json.Unmarshal(w.Body.Bytes(), &envelope); err != nil || w.Code != tc.status {
			t.Fatalf("bulk %s: %d %s", tc.ids, w.Code, w.Body)
		}
		rows := envelope.Data.Cams
		if tc.status == 200 {
			if len(rows) != 2 || rows[0].ID != 5 || rows[1].ID != 3 || strings.Contains(w.Body.String(), "inline-secret") || strings.Contains(w.Body.String(), `"settings"`) {
				t.Fatalf("unexpected bulk projection: %s", w.Body)
			}
		} else if len(rows) > 0 {
			t.Fatalf("partial disclosure: %s", w.Body)
		}
	}
}

func TestCameraReads(t *testing.T) {
	for _, tc := range []struct {
		name, method, path, auth, role, code string
		uid                                  int64
		status                               int
		single, list, full                   bool
	}{
		{"owner", "GET", "/v1/cams/3", "Bearer example", "user", "000", 1, 200, true, false, true},
		{"admin", "GET", "/v1/cams/3", "Bearer example", "admin", "000", 2, 200, true, false, true},
		{"guest", "GET", "/v1/cams/3", "Bearer example", "user", "000", 2, 200, true, false, false},
		{"guest list", "GET", "/v1/cams?sort_by=name&order=desc&search_column=enabled&search_method=equals&search=1&limit=1", "Bearer example", "user", "000", 2, 200, false, true, false},
		{"empty page", "GET", "/v1/cams?offset=1", "Bearer example", "user", "019", 2, 200, false, true, false},
		{"missing or invisible", "GET", "/v1/cams/4", "Bearer example", "user", "215", 2, 404, true, false, false},
		{"bad id", "GET", "/v1/cams/nan", "Bearer example", "user", "269", 2, 422, false, false, false},
		{"bad integer query", "GET", "/v1/cams?search_column=enabled&search_method=equals&search=yes", "Bearer example", "user", "066", 2, 400, false, false, false},
		{"secret sort", "GET", "/v1/cams?sort_by=password", "Bearer example", "user", "125", 2, 400, false, false, false},
		{"query token not accepted", "GET", "/v1/cams/3?token=example", "", "user", "177", 2, 401, false, false, false},
		{"no writes", "PATCH", "/v1/cams/3", "Bearer example", "admin", "217", 2, 404, false, false, false},
		{"no media", "GET", "/v1/cams/3/hls", "Bearer example", "admin", "217", 2, 404, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &stubCameraReads{stubSessions: stubSessions{p: store.Principal{UserID: tc.uid, Role: tc.role}}}
			h, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest(tc.method, tc.path, nil)
			if tc.auth != "" {
				r.Header.Set("Authorization", tc.auth)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			var body struct {
				Code string                     `json:"code"`
				Data map[string]json.RawMessage `json:"data"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if w.Code != tc.status || body.Code != tc.code || repo.single != tc.single || repo.list != tc.list {
				t.Fatalf("unexpected result %d %s (repository calls single=%t list=%t)", w.Code, w.Body, repo.single, repo.list)
			}
			if tc.code == "000" && w.Header().Get("Cache-Control") != "private, no-store" {
				t.Fatal("camera metadata may be cached")
			}
			if tc.code == "000" {
				single, list := body.Data["cam"], body.Data["cams"]
				if tc.single && single == nil || tc.list && (list == nil || body.Data["settings"] == nil) {
					t.Fatal("missing camera data or list settings")
				}
				if tc.full {
					if !strings.Contains(w.Body.String(), `"address":"user:inline-secret@example.test"`) || !strings.Contains(w.Body.String(), `"path":"/test?token=inline-secret"`) {
						t.Fatal("owner's source metadata missing")
					}
				} else if strings.Contains(w.Body.String(), "inline-secret") || !strings.Contains(w.Body.String(), `"address":null`) || !strings.Contains(w.Body.String(), `"path":""`) {
					t.Fatal("invitee source metadata not redacted")
				}
				for _, secretKey := range []string{"notify", "username", "password", "control_address", "control_port", "control_username", "control_password", "record_metadata"} {
					if strings.Contains(w.Body.String(), `"`+secretKey+`":`) != tc.full {
						t.Errorf("unexpected inclusion/omission of %q", secretKey)
					}
				}
			}
			if tc.name == "guest list" && (repo.q.Limit != 1 || len(repo.q.Sort) != 1 || !repo.q.Sort[0].Desc || len(repo.q.Search) != 1 || repo.q.Search[0].Value != "1") {
				t.Fatalf("list query ignored: %+v", repo.q)
			}
			if tc.name == "empty page" && string(body.Data["cams"]) != "[]" {
				t.Fatalf("empty cameras array missing: %s", w.Body)
			}
		})
	}
}

func TestCameraReadLimiterSharedAcrossRoutes(t *testing.T) {
	now := time.Unix(100_000, 0)
	repo := &stubCameraReads{stubSessions: stubSessions{p: store.Principal{UserID: 1}}}
	h, err := newServer("", func() time.Time { return now }, repo)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i <= 60; i++ {
		path := "/v1/cams"
		if i%2 == 0 {
			path += "/3"
		}
		r := httptest.NewRequest("GET", path, nil)
		r.Header.Set("Authorization", "Bearer example")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if i < 60 && w.Code != 200 {
			t.Fatalf("request %d failed: %d %s", i, w.Code, w.Body)
		}
		if i == 60 && (w.Code != 429 || !strings.Contains(w.Body.String(), `"code":"321"`)) {
			t.Fatalf("camera quota not applied: %d %s", w.Code, w.Body)
		}
	}
}
