package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ userDeleteRepository = store.Store{}

type stubUserDeletes struct {
	stubSessions
	actor    store.Principal
	id       int64
	calls    int
	err      error
	batches  [][]int64
	failures map[int64]error
}

func (s *stubUserDeletes) DeleteUser(_ context.Context, actor store.Principal, id int64) error {
	s.calls++
	s.actor, s.id = actor, id
	s.batches = append(s.batches, []int64{id})
	if err := s.failures[id]; err != nil {
		return err
	}
	return s.err
}

func (s *stubUserDeletes) DeleteUsers(_ context.Context, actor store.Principal, ids []int64) (int64, error) {
	s.actor = actor
	s.batches = append(s.batches, ids)
	for _, id := range ids {
		if err := s.failures[id]; err != nil {
			return id, err
		}
	}
	return 0, nil
}

// Exercise the handler in isolation so tests don't implicitly enable it.
func invokeUserDelete(s *server, r *http.Request) (*httptest.ResponseRecorder, bool) {
	info := requestInfo{id: requestID(), start: s.now(), overrides: make(http.Header)}
	r = r.WithContext(context.WithValue(r.Context(), requestKey{}, info))
	w := httptest.NewRecorder()
	return w, s.serveUserDelete(&responseWriter{ResponseWriter: w, info: info, now: s.now}, r)
}

func TestUserDeleteWire(t *testing.T) {
	for _, tc := range []struct {
		name, path, body, contentType, code string
		status                              int
		repoErr                             error
		calls                               int
		role                                string
		noAuth, media                       bool
	}{
		{name: "empty body", path: "/7", code: "009", status: 200, calls: 1},
		{name: "whitespace body", path: "/7", body: " \t\r\n", code: "009", status: 200, calls: 1},
		{name: "validated options only", path: "/0_7.00?partial_allowed=bad", body: `{"data":{},"options":{"partial_allowed":true}}`, contentType: "application/json; charset=utf-8", code: "009", status: 200, calls: 1},
		{name: "invalid options query", path: "/7?partial_allowed=bad", code: "066", status: 400},
		{name: "content type enforced before auth", path: "/7", body: `{"data":{}}`, code: "264", status: 415, noAuth: true},
		{name: "malformed json before auth", path: "/7", body: `{`, contentType: "application/json", code: "063", status: 400, noAuth: true},
		{name: "envelope requires data", path: "/7", body: `{}`, contentType: "application/json", code: "269", status: 422},
		{name: "ordinary user cannot delete self", path: "/8", code: "186", status: 403, role: "user"},
		{name: "ordinary user cannot delete others", path: "/7", code: "186", status: 403, role: "user"},
		{name: "demotion race", path: "/7", code: "186", status: 403, repoErr: store.ErrForbidden, calls: 1},
		{name: "revocation race", path: "/7", code: "167", status: 401, repoErr: store.ErrTokenInvalid, calls: 1},
		{name: "admin self guard", path: "/7", code: "307", status: 423, repoErr: store.ErrUserDeleteSelf, calls: 1},
		{name: "unsafe store dependency", path: "/7", code: "307", status: 423, repoErr: store.ErrUserDeleteLocked, calls: 1},
		{name: "live media dependency", path: "/7", code: "307", status: 423, media: true},
		{name: "missing user", path: "/7", code: "215", status: 404, repoErr: store.ErrUserNotFound, calls: 1},
		{name: "bad id", path: "/bulk", code: "269", status: 422},
		{name: "no authentication", path: "/7", code: "177", status: 401, noAuth: true},
		{name: "database errors redacted", path: "/7", code: "332", status: 500, repoErr: errors.New("private-driver-detail"), calls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := store.Principal{UserID: 8, SessionID: 42, Role: "admin"}
			if tc.role != "" {
				p.Role = tc.role
			}
			repo := &stubUserDeletes{stubSessions: stubSessions{p: p}, err: tc.repoErr}
			s, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			if tc.media {
				s.streamManager = &ingest.Manager{}
			}
			r := httptest.NewRequest(http.MethodDelete, "/v1/users"+tc.path, strings.NewReader(tc.body))
			if !tc.noAuth {
				r.Header.Set("Authorization", "Bearer example")
			}
			r.Header.Set("Content-Type", tc.contentType)
			w, handled := invokeUserDelete(s, r)
			if !handled {
				t.Fatal("single user delete was not handled")
			}
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			if w.Header().Get("Cache-Control") != "private, no-store" || strings.Contains(w.Body.String(), "private-driver-detail") {
				t.Fatal("response may expose private data")
			}
			if repo.calls != tc.calls || tc.calls != 0 && (repo.actor != p || repo.id != 7) {
				t.Fatalf("delete scope: calls=%d, principal=%#v, id=%d", repo.calls, repo.actor, repo.id)
			}
			if tc.code == "009" {
				assertSessionItemJSON(t, env["data"], `{"user":{"id":7}}`)
			} else if tc.code == "215" {
				assertSessionItemJSON(t, env["error"], `{"error":"Пользователь не найден","path":{"id":{"error":"object not found","type":"int","value":7}}}`)
			}
		})
	}
}

func TestUserDeleteRouteAndWriteBudget(t *testing.T) {
	repo := &stubUserDeletes{stubSessions: stubSessions{p: store.Principal{UserID: 8, SessionID: 42, Role: "admin"}}}
	s, err := newServer("", func() time.Time { return time.Unix(1_700_000_000, 0) }, repo)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/v1/users", "/v1/users/", "/v1/users/bulk/7,8/extra", "/v1/users/7/sessions/4", "/v1/cams/7"} {
		if _, handled := invokeUserDelete(s, httptest.NewRequest(http.MethodDelete, path, nil)); handled {
			t.Fatalf("handled out-of-scope path %s", path)
		}
	}
	if _, handled := invokeUserDelete(s, httptest.NewRequest(http.MethodGet, "/v1/users/7", nil)); handled {
		t.Fatal("handled GET")
	}
	w, handled := invokeUserDelete(s, httptest.NewRequest(http.MethodDelete, "https://example.test/v1/users/7/?partial_allowed=false", nil))
	if !handled || w.Code != 307 || w.Header().Get("Cursed-Code") != "055" || w.Body.Len() != 0 ||
		w.Header().Get("Location") != "https://example.test/v1/users/7?partial_allowed=false" || repo.calls != 0 {
		t.Fatalf("unexpected redirect: %d %v %s", w.Code, w.Header(), w.Body)
	}
	for i := 0; i <= 20; i++ {
		path := "/v1/users/7"
		if i == 20 {
			path = "/v1/users/bulk/7,9"
		}
		r := httptest.NewRequest(http.MethodDelete, path, nil)
		r.Header.Set("Authorization", "Bearer example")
		w, _ := invokeUserDelete(s, r)
		if i == 20 {
			checkSessionItemEnvelope(t, w, 429, "321")
		} else {
			checkSessionItemEnvelope(t, w, 200, "009")
		}
	}
	if repo.calls != 20 {
		t.Fatalf("called delete %d times, want 20", repo.calls)
	}
}

func TestUserDeleteBulk(t *testing.T) {
	var lots []string
	for i := range 101 {
		lots = append(lots, strconv.Itoa(i+1))
	}
	const missing = `{"id":99,"error":{"error":"Пользователь не найден","path":{"id":{"error":"object not found","type":"int","value":99}}}}`
	for _, tc := range []struct {
		name, path, body, code, data string
		status                       int
		batches                      [][]int64
		disabled, media, ordinary    bool
	}{
		{name: "default off", path: "7,9", disabled: true, status: 404, code: "217"},
		{name: "admin only", path: "7,9?partial_allowed=true", ordinary: true, status: 403, code: "186"},
		{name: "live media", path: "7,9?partial_allowed=true", media: true, status: 423, code: "307"},
		{name: "bulk cap", path: strings.Join(lots, ","), status: 400, code: "132"},
		{name: "partial full success", path: "7,9?partial_allowed=true", status: 200, code: "009", batches: [][]int64{{7}, {9}}, data: `{"users":[{"id":7},{"id":9}]}`},
		{name: "malformed ids", path: "7,,9", status: 422, code: "269"},
		{name: "bad option", path: "7,9?partial_allowed=bad", status: 400, code: "066"},
		{name: "atomic deduplicated", path: "9,7,09", status: 200, code: "009", batches: [][]int64{{9, 7}}, data: `{"users":[{"id":9},{"id":7}]}`},
		{name: "atomic missing", path: "7,99", status: 404, code: "215", batches: [][]int64{{7, 99}}, data: `{}`},
		{name: "body overrides query", path: "7,8?partial_allowed=true", body: `{"data":{},"options":{"partial_allowed":false}}`, status: 423, code: "307", batches: [][]int64{{7, 8}}, data: `{}`},
		{name: "explicit partial", path: "7,99,5,9,7?partial_allowed=bad", body: `{"data":{},"options":{"partial_allowed":true}}`, status: 200, code: "012", batches: [][]int64{{7}, {99}, {5}, {9}}, data: `{"users":{"succeeded":[{"id":7},{"id":9}],"failed":[` + missing + `,{"id":5,"error":{"error":"User has dependencies that require lifecycle cleanup"}}]}}`},
		{name: "all missing", path: "99?partial_allowed=true", status: 404, code: "215", batches: [][]int64{{99}}, data: `{"users":{"succeeded":[],"failed":[` + missing + `]}}`},
		{name: "mixed failures", path: "8,99?partial_allowed=true", status: 422, code: "269", batches: [][]int64{{8}, {99}}, data: `{"users":{"succeeded":[],"failed":[{"id":8,"error":{"error":"The acting administrator cannot delete their own account"}},` + missing + `]}}`},
		{name: "revocation stops partial", path: "7,6,9?partial_allowed=true", status: 401, code: "167", batches: [][]int64{{7}, {6}}},
		{name: "demotion stops partial", path: "7,4,9?partial_allowed=true", status: 403, code: "186", batches: [][]int64{{7}, {4}}},
		{name: "driver failure stops partial", path: "7,3,9?partial_allowed=true", status: 500, code: "332", batches: [][]int64{{7}, {3}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := store.Principal{UserID: 8, SessionID: 42, Role: "admin"}
			if tc.ordinary {
				p.Role = "user"
			}
			repo := &stubUserDeletes{stubSessions: stubSessions{p: p}, failures: map[int64]error{99: store.ErrUserNotFound, 8: store.ErrUserDeleteSelf, 5: store.ErrUserDeleteLocked, 6: store.ErrTokenInvalid, 4: store.ErrForbidden, 3: errors.New("private-driver-detail")}}
			s, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			if !tc.disabled {
				s.allowQuiescentUserDelete = true
			}
			if tc.media {
				s.streamManager = &ingest.Manager{}
			}
			r := httptest.NewRequest(http.MethodDelete, "/v1/users/bulk/"+tc.path, strings.NewReader(tc.body))
			r.Header.Set("Authorization", "Bearer example")
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			if !reflect.DeepEqual(repo.batches, tc.batches) || len(repo.batches) > 0 && repo.actor != p {
				t.Fatalf("unexpected scope: %#v %#v", repo.batches, repo.actor)
			}
			if strings.Contains(w.Body.String(), "private-driver-detail") {
				t.Fatal("database detail leaked")
			}
			if tc.data != "" {
				assertSessionItemJSON(t, env["data"], tc.data)
			}
		})
	}
}
