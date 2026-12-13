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

type stubMotionReads struct {
	stubSessions
	single, list bool
	q            store.RuntimeQuery
	principal    store.Principal
}

func (s *stubMotionReads) ReadMotionEvent(_ context.Context, p store.Principal, id int64) (store.MotionEventMetadata, error) {
	s.single, s.principal = true, p
	filename := "20_car.jpg"
	switch id {
	case 11:
		return store.MotionEventMetadata{}, store.ErrForbidden
	case 12:
		return store.MotionEventMetadata{}, store.ErrMotionEventNotFound
	case 13:
		return store.MotionEventMetadata{}, store.ErrCameraNotFound
	case 14:
		filename = "https://bucket.test/private/20_car.jpg?signature=test-secret"
	}
	return store.MotionEventMetadata{ID: id, CameraID: 3, DetectedAt: 20, ObjectType: "car", Confidence: 0.75, ObjectSize: 0.5, PhotoFilename: filename}, nil
}

func (s *stubMotionReads) ListMotionEvents(_ context.Context, p store.Principal, id int64, q store.RuntimeQuery) ([]store.MotionEventMetadata, int, error) {
	s.list, s.principal, s.q = true, p, q
	switch id {
	case 4:
		return nil, 0, store.ErrForbidden
	case 5:
		return nil, 0, store.ErrCameraNotFound
	}
	if len(q.Search) > 0 && q.Search[0].Value == "NaN" {
		return nil, 0, store.MotionSearchIntegerError{Value: "NaN"}
	}
	if q.Offset != 0 {
		return nil, 1, nil
	}
	return []store.MotionEventMetadata{{ID: 10, CameraID: id, DetectedAt: 20, PhotoFilename: `C:\private\test-secret.jpg`}}, 1, nil
}

func TestMotionReadRoutes(t *testing.T) {
	for _, tc := range []struct {
		name, method, path, code, eventKey, pathField string
		status                                        int
		single, list, noAuth                          bool
	}{
		{name: "detail", path: "/v1/motion_events/10?expand=no", code: "000", eventKey: "motion_event", status: 200, single: true},
		{name: "unsafe filename", path: "/v1/motion_events/14", code: "000", eventKey: "motion_event", status: 200, single: true},
		{name: "list default", path: "/v1/cams/3/motion_events?order=asc", code: "000", eventKey: "motion_events", status: 200, list: true},
		{name: "list explicit", path: "/v1/cams/3/motion_events?sort_by=confidence,detected_at&order=asc,desc&limit=200&search_column=license_plate&search=ABC&search_method=starts", code: "000", eventKey: "motion_events", status: 200, list: true},
		{name: "empty page", path: "/v1/cams/3/motion_events?offset=2", code: "019", eventKey: "motion_events", status: 200, list: true},
		{name: "missing event", path: "/v1/motion_events/12", code: "215", status: 404, single: true},
		{name: "orphan event", path: "/v1/motion_events/13", code: "215", status: 404, single: true},
		{name: "missing camera", path: "/v1/cams/5/motion_events", code: "215", status: 404, list: true},
		{name: "forbidden detail", path: "/v1/motion_events/11", code: "189", status: 403, single: true},
		{name: "forbidden list", path: "/v1/cams/4/motion_events", code: "189", status: 403, list: true},
		{name: "invalid camera id", path: "/v1/cams/bad/motion_events", code: "269", pathField: "cam_id", status: 422},
		{name: "invalid event id", path: "/v1/motion_events/bad", code: "269", pathField: "event_id", status: 422},
		{name: "limit too high", path: "/v1/cams/3/motion_events?limit=201&sort_by=photo_key", code: "158", status: 400},
		{name: "limit too low", path: "/v1/cams/3/motion_events?limit=0", code: "129", status: 400},
		{name: "limit bounds before offset bounds", path: "/v1/cams/3/motion_events?limit=201&offset=-1", code: "158", status: 400},
		{name: "offset parsing before limit bounds", path: "/v1/cams/3/motion_events?limit=201&offset=bad", code: "129", status: 400},
		{name: "filter unsupported", path: "/v1/cams/3/motion_events?filter=x&limit=0", code: "153", status: 400},
		{name: "expand unsupported", path: "/v1/cams/3/motion_events?expand=x", code: "351", status: 501},
		{name: "key not sortable", path: "/v1/cams/3/motion_events?sort_by=photo_key", code: "125", status: 400},
		{name: "filename not searchable", path: "/v1/cams/3/motion_events?search_column=photo_filename&search=test", code: "127", status: 400},
		{name: "invalid integer search", path: "/v1/cams/3/motion_events?search_column=id&search_method=equals&search=NaN", code: "066", status: 400, list: true},
		{name: "token query not allowed", path: "/v1/motion_events/10?token=example", code: "177", status: 401, noAuth: true},
		{name: "no photos", path: "/v1/motion_events/10/photo", code: "217", status: 404},
		{name: "no status", path: "/v1/cams/3/motion/status", code: "217", status: 404},
		{name: "no control", method: "POST", path: "/v1/cams/3/motion/start", code: "217", status: 404},
		{name: "no deletion", method: "DELETE", path: "/v1/motion_events/10", code: "217", status: 404},
		{name: "no unscoped list", path: "/v1/motion_events", code: "217", status: 404},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := store.Principal{UserID: 2, Role: "user"}
			repo := &stubMotionReads{stubSessions: stubSessions{p: p}}
			h, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest(tc.method, tc.path, nil)
			if !tc.noAuth {
				r.Header.Set("Authorization", "Bearer example")
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			var body struct {
				Code  string                     `json:"code"`
				Data  map[string]json.RawMessage `json:"data"`
				Error map[string]json.RawMessage `json:"error"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if w.Code != tc.status || body.Code != tc.code || repo.single != tc.single || repo.list != tc.list {
				t.Fatalf("got status=%d single=%t list=%t body=%s", w.Code, repo.single, repo.list, w.Body)
			}
			if (tc.list || tc.single) && (repo.principal.UserID != p.UserID || repo.principal.Role != p.Role) {
				t.Fatalf("authenticated principal not forwarded: %+v", repo.principal)
			}
			if tc.pathField != "" && !strings.Contains(string(body.Error["path"]), `"`+tc.pathField+`"`) {
				t.Fatalf("invalid path field: %s", w.Body)
			}
			if tc.eventKey != "" && (body.Data[tc.eventKey] == nil || w.Header().Get("Cache-Control") != "private, no-store") {
				t.Fatalf("missing motion metadata or private cache directive: %s", w.Body)
			}
			for _, forbidden := range []string{"test-secret", `"photo_key":`, `"photo_state":`} {
				if strings.Contains(string(body.Data[tc.eventKey]), forbidden) {
					t.Fatalf("unsafe field in response: %s", w.Body)
				}
			}
			switch tc.name {
			case "detail":
				if body.Data["settings"] != nil || !strings.Contains(string(body.Data[tc.eventKey]), `"photo_filename":"20_car.jpg"`) || !strings.Contains(string(body.Data[tc.eventKey]), `"bbox_x":null`) {
					t.Fatalf("unexpected detail projection: %s", w.Body)
				}
			case "list default":
				settings := string(body.Data["settings"])
				if repo.q.Limit != 50 || !strings.Contains(settings, `"order":"desc"`) || !strings.Contains(settings, `"sort_by":null`) {
					t.Fatalf("unexpected defaults: %+v %s", repo.q, settings)
				}
			case "list explicit":
				if repo.q.Limit != 200 || len(repo.q.Sort) != 2 || repo.q.Sort[0].Desc || !repo.q.Sort[1].Desc || len(repo.q.Search) != 1 || repo.q.Search[0].Value != "ABC" {
					t.Fatalf("unexpected query: %+v", repo.q)
				}
			case "empty page":
				if string(body.Data[tc.eventKey]) != "[]" || !strings.Contains(string(body.Data["settings"]), `"total":1`) {
					t.Fatalf("unexpected empty page: %s", w.Body)
				}
			case "limit too high", "limit too low":
				if !strings.Contains(string(body.Error["query"]), `"max":200`) {
					t.Fatalf("wrong maximum: %s", w.Body)
				}
			}
		})
	}
}

func TestMotionReadLimiterSharedAcrossRoutes(t *testing.T) {
	now := time.Unix(100_000, 0)
	repo := &stubMotionReads{stubSessions: stubSessions{p: store.Principal{UserID: 1}}}
	h, err := newServer("", func() time.Time { return now }, repo)
	if err != nil {
		t.Fatal(err)
	}
	get := func(path string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("GET", path, nil)
		r.Header.Set("Authorization", "Bearer example")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	for range 60 {
		if w := get("/v1/cams/3/motion_events"); w.Code != 200 {
			t.Fatalf("unexpected pre-exhaustion status: %d %s", w.Code, w.Body)
		}
	}
	if w := get("/v1/motion_events/10"); w.Code != 429 || repo.single || w.Header().Get("Retry-After") == "" {
		t.Fatalf("motion read limit not shared: %d %s", w.Code, w.Body)
	}
	now = now.Add(time.Second)
	if w := get("/v1/motion_events/10"); w.Code != 200 || !repo.single {
		t.Fatalf("budget did not refill: %d %s", w.Code, w.Body)
	}
}
