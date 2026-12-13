package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ cameraDeleteRepository = store.Store{}
var _ cameraBulkDeleteRepository = store.Store{}

type stubBulkCameraDeletes struct {
	stubCameraDeletes
	ids      []int64
	partial  bool
	outcomes map[int64]error
}

func (s *stubBulkCameraDeletes) DeleteCameras(_ context.Context, p store.Principal, ids []int64, partial bool) (map[int64]error, error) {
	s.calls++
	s.actor, s.ids, s.partial = p, ids, partial
	return s.outcomes, s.err
}

func TestCameraDeleteBulkWire(t *testing.T) {
	const missing = `{"id":8,"error":{"error":"Camera not found"}}`
	const imported = `{"id":7,"error":{"error":"Импортированную камеру можно удалить только вместе с соединением"}}`
	for _, tc := range []struct {
		name, path, body                 string
		disabled, media, noAuth, partial bool
		ids                              []int64
		outcomes                         map[int64]error
		err                              error
		status                           int
		code, data                       string
	}{
		{name: "default off", path: "7,8", disabled: true, status: 404, code: "217"},
		{name: "no auth", path: "7,8", noAuth: true, status: 401, code: "177"},
		{name: "live media", path: "7,8?partial_allowed=true", media: true, status: 423, code: "307"},
		{name: "invalid ids", path: "7,,8", status: 422, code: "269"},
		{name: "invalid option", path: "7?partial_allowed=maybe", status: 400, code: "066"},
		{name: "invalid envelope", path: "7", body: `{"options":{"partial_allowed":true}}`, status: 422, code: "269"},
		{name: "deduplicated success", path: "9,7,9", ids: []int64{9, 7}, outcomes: map[int64]error{9: nil, 7: nil}, status: 200, code: "009", data: `{"cams":[{"id":9},{"id":7}]}`},
		{name: "atomic override", path: "7,8?partial_allowed=yes", body: `{"data":{},"options":{"partial_allowed":false}}`, ids: []int64{7, 8}, err: store.ErrCameraNotManageable, status: 403, code: "189"},
		{name: "partial override", path: "9,8,7,6?partial_allowed=bad", body: `{"data":{},"options":{"partial_allowed":true}}`, ids: []int64{9, 8, 7, 6}, partial: true, outcomes: map[int64]error{9: nil, 8: store.ErrCameraNotFound, 7: store.ErrImportedCameraDeleteViaConnection, 6: nil}, status: 200, code: "012", data: `{"cams":{"succeeded":[{"id":9},{"id":6}],"failed":[` + missing + `,` + imported + `]}}`},
		{name: "all rejected imported first", path: "7,8?partial_allowed=on", ids: []int64{7, 8}, partial: true, outcomes: map[int64]error{7: store.ErrImportedCameraDeleteViaConnection, 8: store.ErrCameraNotFound}, status: 400, code: "400", data: `{"cams":{"succeeded":[],"failed":[` + imported + `,` + missing + `]}}`},
		{name: "all rejected missing first", path: "8,7?partial_allowed=true", ids: []int64{8, 7}, partial: true, outcomes: map[int64]error{7: store.ErrImportedCameraDeleteViaConnection, 8: store.ErrCameraNotFound}, status: 404, code: "215", data: `{"cams":{"succeeded":[],"failed":[` + missing + `,` + imported + `]}}`},
		{name: "database failure", path: "7?partial_allowed=1", ids: []int64{7}, partial: true, err: errors.New("private-driver"), status: 500, code: "332"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &stubBulkCameraDeletes{outcomes: tc.outcomes}
			repo.p = store.Principal{UserID: 8, Role: "user"}
			repo.err = tc.err
			s, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			s.allowQuiescentCameraDelete = !tc.disabled
			if tc.media {
				s.streamManager = &ingest.Manager{}
			}
			auth := "Bearer example"
			if tc.noAuth {
				auth = ""
			}
			w := cameraPatchRequest(s, http.MethodDelete, "/v1/cams/bulk/"+tc.path, tc.body, auth)
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			assertSessionItemJSON(t, env["data"], tc.data)
			if strings.Contains(w.Body.String(), "private-driver") || !reflect.DeepEqual(repo.ids, tc.ids) || repo.partial != tc.partial || tc.ids == nil && repo.calls != 0 || tc.ids != nil && (repo.actor != repo.p || repo.calls != 1) {
				t.Fatalf("unexpected scope: %#v", repo)
			}
		})
	}
}

type stubCameraDeletes struct {
	stubCameraCreates
	actor store.Principal
	id    int64
	calls int
	err   error
}

func (s *stubCameraDeletes) DeleteCamera(_ context.Context, actor store.Principal, id int64) error {
	s.calls++
	s.actor, s.id = actor, id
	return s.err
}

// Exercise the handler directly to check whether it claims a route.
func invokeCameraDelete(s *server, method, path, body, auth string) (*httptest.ResponseRecorder, bool) {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Authorization", auth)
	info := requestInfo{id: requestID(), start: s.now(), overrides: make(http.Header)}
	r = r.WithContext(context.WithValue(r.Context(), requestKey{}, info))
	w := httptest.NewRecorder()
	return w, s.serveCameraDelete(&responseWriter{ResponseWriter: w, info: info, now: s.now}, r)
}

func TestCameraDeleteWire(t *testing.T) {
	for _, tc := range []struct {
		name, path, code string
		status           int
		repoErr          error
		calls            int
		role             string
		noAuth, media    bool
	}{
		{name: "owner delete", path: "/7", code: "009", status: 200, calls: 1},
		{name: "admin delete", path: "/7?partial_allowed=true", code: "009", status: 200, calls: 1, role: "admin"},
		{name: "direct guest cannot manage", path: "/7", code: "189", status: 403, calls: 1, repoErr: store.ErrCameraNotManageable},
		{name: "missing or invisible", path: "/7", code: "215", status: 404, calls: 1, repoErr: store.ErrCameraNotFound},
		{name: "imported", path: "/7", code: "400", status: 400, calls: 1, repoErr: store.ErrImportedCameraDeleteViaConnection},
		{name: "unsafe store dependency", path: "/7", code: "307", status: 423, calls: 1, repoErr: store.ErrCameraDeleteLocked},
		{name: "live media configured", path: "/7", code: "307", status: 423, media: true},
		{name: "no authentication", path: "/7", code: "177", status: 401, noAuth: true},
		{name: "invalid principal", path: "/7", code: "167", status: 401, role: "guest"},
		{name: "malformed id", path: "/nan", code: "269", status: 422},
		{name: "database errors redacted", path: "/7", code: "332", status: 500, calls: 1, repoErr: errors.New("private-driver-detail")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := store.Principal{UserID: 8, Role: "user"}
			if tc.role != "" {
				p.Role = tc.role
			}
			repo := &stubCameraDeletes{err: tc.repoErr}
			repo.p = p
			s, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			if tc.media {
				s.streamManager = &ingest.Manager{}
			}
			auth := "Bearer example"
			if tc.noAuth {
				auth = ""
			}
			// Single DELETE does not interpret body options or other body content.
			w, handled := invokeCameraDelete(s, http.MethodDelete, "/v1/cams"+tc.path, "private-body-detail", auth)
			if !handled {
				t.Fatal("single camera delete was not handled")
			}
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			if w.Header().Get("Cache-Control") != "private, no-store" || strings.Contains(w.Body.String(), "private-") {
				t.Fatal("response may expose private data")
			}
			if repo.calls != tc.calls || tc.calls != 0 && (repo.actor != p || repo.id != 7) {
				t.Fatalf("delete scope: calls=%d, principal=%#v, id=%d", repo.calls, repo.actor, repo.id)
			}
			if tc.status == 200 {
				want := map[string]any{"cam": map[string]any{"id": float64(7)}}
				if !reflect.DeepEqual(env["data"], want) {
					t.Fatalf("deletion data: got %v, want %v", env["data"], want)
				}
			}
		})
	}
}

func TestCameraDeleteDispatchRequiresOptIn(t *testing.T) {
	repo := &stubCameraDeletes{}
	repo.p = store.Principal{UserID: 8, Role: "user"}
	s, err := newServer("", time.Now, repo)
	if err != nil {
		t.Fatal(err)
	}
	const auth = "Bearer example"
	checkSessionItemEnvelope(t, cameraPatchRequest(s, http.MethodDelete, "/v1/cams/7", "", auth), 404, "217")
	if repo.calls != 0 {
		t.Fatal("default-off DELETE reached the repository")
	}
	s.allowQuiescentCameraDelete = true
	checkSessionItemEnvelope(t, cameraPatchRequest(s, http.MethodDelete, "/v1/cams/7", "", auth), 200, "009")
	if repo.calls != 1 || repo.id != 7 {
		t.Fatal("enabled DELETE did not reach the repository once")
	}
}

func TestCameraDeleteRoutingAndWriteLimit(t *testing.T) {
	const auth = "Bearer example"
	repo := &stubCameraDeletes{}
	repo.p = store.Principal{UserID: 8, Role: "user"}
	s, err := newServer("", func() time.Time { return time.Unix(1_700_000_000, 0) }, repo)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/v1/cams", "/v1/cams/", "/v1/cams/bulk", "/v1/cams/bulk/7,8", "/v1/cams/7/stream", "/v1/switches/7"} {
		if _, handled := invokeCameraDelete(s, http.MethodDelete, path, "", auth); handled {
			t.Fatalf("handled out-of-scope path %s", path)
		}
	}
	for _, method := range []string{http.MethodGet, http.MethodPatch, http.MethodOptions} {
		if _, handled := invokeCameraDelete(s, method, "/v1/cams/7", "", auth); handled {
			t.Fatalf("handled out-of-scope method %s", method)
		}
	}
	w, handled := invokeCameraDelete(s, http.MethodDelete, "/v1/cams/7/?partial_allowed=false", "", auth)
	if !handled || w.Code != 307 || w.Header().Get("Cursed-Code") != "055" || w.Header().Get("Location") != "http://example.com/v1/cams/7?partial_allowed=false" || repo.calls != 0 {
		t.Fatalf("unexpected redirect: %d %v", w.Code, w.Header())
	}
	const create = `{"data":{"cam":` + cameraCreateGood + `}}`
	for range 10 {
		checkSessionItemEnvelope(t, cameraPatchRequest(s, http.MethodPost, "/v1/cams", create, auth), 201, "039")
		w, _ := invokeCameraDelete(s, http.MethodDelete, "/v1/cams/7", "", auth)
		checkSessionItemEnvelope(t, w, 200, "009")
	}
	w, _ = invokeCameraDelete(s, http.MethodDelete, "/v1/cams/7", "", auth)
	checkSessionItemEnvelope(t, w, 429, "321")
	checkSessionItemEnvelope(t, cameraPatchRequest(s, http.MethodPost, "/v1/cams", create, auth), 429, "321")
	if repo.calls != 10 {
		t.Fatal("redirect, out-of-scope or rate-limited request reached the repository")
	}
}
