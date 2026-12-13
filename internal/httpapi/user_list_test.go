package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/listquery"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ userListRepository = store.Store{}

type stubUserList struct {
	stubSessions
	rows      []store.UserProfile
	total     int64
	listErr   error
	calls     int
	principal store.Principal
}

func (s *stubUserList) ListUserProfiles(_ context.Context, p store.Principal, _ listquery.Query) ([]store.UserProfile, int64, error) {
	s.calls++
	s.principal = p
	return s.rows, s.total, s.listErr
}

func dispatchUserList(s *server, r *http.Request) (*httptest.ResponseRecorder, bool) {
	info := requestInfo{id: "test", start: s.now(), overrides: make(http.Header)}
	r = r.WithContext(context.WithValue(r.Context(), requestKey{}, info))
	w := httptest.NewRecorder()
	writeLimitHeaders(w.Header(), info.start, 299, 0, capacity, refillPerSecond)
	return w, s.serveUserList(&responseWriter{ResponseWriter: w, info: info, now: s.now}, r)
}

func TestUserListWire(t *testing.T) {
	const profile = `{"id":7,"name":"A","surname":"B","email":"a@example.invalid","role":"user","allow_record":0,"allow_tuya_local":0,"local_connections_allowed":false,"motion_detection_allowed":0,"push":null,"push_metadata":null,"added_at":10,"updated_at":20}`
	const defaultSettings = `{"total":1,"limit":25,"offset":0,"order":"asc","sort_by":null,"search":null,"search_column":null,"search_method":null,"filter":null}`
	const normalizedSettings = `{"total":3,"limit":1,"offset":3,"order":"desc,desc","sort_by":"surname,name","search":"'A;B,C',mail","search_column":"email,email","search_method":"include,include","filter":null}`
	p := store.Principal{UserID: 7, Role: "user"}
	admin := store.Principal{UserID: 8, Role: "admin"}
	for _, tc := range []struct {
		name, query, token, code, data, failure string
		status, calls                           int
		principal                               store.Principal
		rows                                    []store.UserProfile
		total                                   int64
		authErr, listErr                        error
	}{
		{name: "regular user, defaults and projection", principal: p, token: "Bearer example", calls: 1, code: "000", status: 200, total: 1,
			rows: []store.UserProfile{{ID: 7, Name: "A", Surname: "B", Email: "a@example.invalid", Role: "user", AddedAt: 10, UpdatedAt: 20}},
			data: `{"users":[` + profile + `],"settings":` + defaultSettings + `}`},
		{name: "admin empty page retains total and echoes normalized options", query: "?limit=999&limit=1&offset=3&sort_by=%27surname%27,name&order=DESC&search=%27A;B,C%27,mail&search_column=email&partial_allowed=bad", principal: admin, token: "Bearer example", calls: 1, code: "019", status: 200, total: 3,
			data: `{"users":[],"settings":` + normalizedSettings + `}`},
		{name: "no token in query", query: "?token=example", status: 401, code: "177", failure: `{"error":"Токен отсутствует","headers":{"Authorization":{"error":"token is required","required":true,"type":"string"}}}`},
		{name: "filter unsupported before page or authentication", query: "?limit=bad&filter=", status: 400, code: "153",
			failure: `{"error":"Advanced filter is not supported by this endpoint","query":{"filter":{"error":"function is not supported"}}}`},
		{name: "expand unavailable", query: "?expand=profile", status: 501, code: "351", failure: `{"error":"Expansion is not implemented on this endpoint","query":{"expand":{"error":"function is not implemented"}}}`},
		{name: "page limit", query: "?limit=256", status: 400, code: "158", failure: `{"error":"Limit is above the maximum","query":{"limit":{"error":"above maximum","type":"int","max":255,"value":256}}}`},
		{name: "sort field allowlist", query: "?sort_by=password", status: 400, code: "125", failure: `{"error":"Invalid sort field","query":{"sort_by":{"error":"field is not sortable","enum":["added_at","email","id","name","role","surname","updated_at"],"value":"password"}}}`},
		{name: "search field allowlist", query: "?search=x&search_column=push_metadata", status: 400, code: "127", failure: `{"error":"Invalid search column","query":{"search_column":{"error":"column is not searchable","enum":["added_at","email","id","name","role","surname","updated_at"],"value":"push_metadata"}}}`},
		{name: "empty position", query: "?search=A,,B&search_column=name", status: 422, code: "297", failure: `{"error":"A multi search list contains an empty position","query":{"search":{"error":"empty position in list","value":"A,,B"}}}`},
		{name: "search list lengths mismatch", query: "?search=A&search_column=name,surname", status: 422, code: "300", failure: `{"error":"Search values, columns and methods have different lengths","query":{"search":{"error":"1 values","actual_length":1},"search_column":{"error":"2 columns","actual_length":2},"search_method":{"error":"1 comparisons","actual_length":1}}}`},
		{name: "numeric operand validated after authentication", query: "?search=not-int&search_column=id&search_method=equals", principal: p, token: "Bearer example", status: 400, code: "066",
			failure: `{"error":"Invalid query parameters","query":{"search":{"error":"must be an integer for this column","type":"int","value":"not-int"}}}`},
		{name: "auth failure precedes numeric comparison validation", query: "?search=not-int&search_column=id&search_method=equals", token: "Bearer example", authErr: store.ErrTokenExpired, status: 401, code: "170", failure: `{"error":"Сессия истекла"}`},
		{name: "database errors redacted", principal: p, token: "Bearer example", calls: 1, status: 500, code: "332", listErr: errors.New("sensitive"), failure: `{"error":"Internal server error"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &stubUserList{stubSessions: stubSessions{p: tc.principal, authErr: tc.authErr}, rows: tc.rows, total: tc.total, listErr: tc.listErr}
			s, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest(http.MethodGet, "/v1/users"+tc.query, nil)
			r.Header.Set("Authorization", tc.token)
			r.Header.Set("User-Agent", "Test Agent")
			w, handled := dispatchUserList(s, r)
			if !handled {
				t.Fatal("dispatcher did not handle users list")
			}
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			assertSessionItemJSON(t, env["data"], tc.data)
			assertSessionItemJSON(t, env["error"], tc.failure)
			if tc.calls != repo.calls || tc.calls != 0 && (repo.principal != tc.principal || repo.gotToken != "example" || repo.gotUA != "Test Agent") {
				t.Fatalf("unexpected calls, scope or authentication: %d %#v %q %q", repo.calls, repo.principal, repo.gotToken, repo.gotUA)
			}
			if tc.status == 401 && w.Header().Get("WWW-Authenticate") != "Bearer" {
				t.Fatalf("missing Bearer challenge: %v", w.Header())
			}
		})
	}
}

func TestUserListBudgetAndDispatch(t *testing.T) {
	repo := &stubUserList{stubSessions: stubSessions{p: store.Principal{UserID: 7, Role: "user"}}}
	s, err := newServer("", func() time.Time { return time.Unix(1_700_000_000, 0) }, repo)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/v1/users/me"}, {http.MethodGet, "/v1/users/7/sessions"},
		{http.MethodGet, "/v1/_cursed/schema/v1/users"}, {http.MethodOptions, "/v1/users"}, {http.MethodPost, "/v1/users"},
	} {
		if _, handled := dispatchUserList(s, httptest.NewRequest(tc.method, tc.path, nil)); handled {
			t.Fatalf("users list should not intercept %s %s", tc.method, tc.path)
		}
	}
	redirect, handled := dispatchUserList(s, httptest.NewRequest(http.MethodGet, "https://example.com/v1/users/?limit=2", nil))
	if !handled || redirect.Code != http.StatusTemporaryRedirect || redirect.Header().Get("Location") != "https://example.com/v1/users?limit=2" || repo.calls != 0 {
		t.Fatalf("unexpected redirect: %d %v (calls=%d)", redirect.Code, redirect.Header(), repo.calls)
	}
	const ip = "192.0.2.1:1234"
	request := func(path string) *http.Request {
		r := httptest.NewRequest(http.MethodGet, path, nil)
		r.Header.Set("Authorization", "Bearer example")
		r.RemoteAddr = ip
		return r
	}
	for range 59 {
		w, _ := dispatchUserList(s, request("/v1/users"))
		checkSessionItemEnvelope(t, w, 200, "019")
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, request("/v1/users/7/sessions"))
	checkSessionItemEnvelope(t, w, 200, "019")
	w, _ = dispatchUserList(s, request("/v1/users?filter="+url.QueryEscape("invalid")))
	checkSessionItemEnvelope(t, w, 429, "321")
	if w.Header().Get("Cursed-Rate-Limit-Limit") != "60" || w.Header().Get("Retry-After") != "2" || repo.calls != 59 {
		t.Fatalf("unexpected budget headers or calls: %v %d", w.Header(), repo.calls)
	}
}
