package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ runtimeReadRepository = store.Store{}

type stubGlobalRead struct {
	stubSessions
	rows      []store.GlobalSetting
	err       error
	calls     int
	principal store.Principal
	gotKey    string
	gotQuery  store.RuntimeQuery
}

func (s *stubGlobalRead) GetGlobalSetting(_ context.Context, p store.Principal, key string) (store.GlobalSetting, int64, error) {
	s.calls++
	s.principal, s.gotKey = p, key
	if len(s.rows) == 0 {
		return store.GlobalSetting{}, 0, s.err
	}
	return s.rows[0], 24, s.err
}

func (s *stubGlobalRead) ListGlobalSettings(_ context.Context, p store.Principal, q store.RuntimeQuery) ([]store.GlobalSetting, int, int64, error) {
	s.calls++
	s.principal, s.gotQuery = p, q
	return s.rows, len(s.rows), 24, s.err
}

func TestGlobalSettingsWire(t *testing.T) {
	const path = "/v1/global_settings"
	const setting = `{"key":"JWT_SECRET_SHARE","value":{"configured":true}}`
	secret, err := store.ProjectGlobalSetting("JWT_SECRET_SHARE", []byte(`"secret-marker"`))
	if err != nil {
		t.Fatal(err)
	}
	admin := store.Principal{UserID: 8, Role: "admin"}
	for _, tc := range []struct {
		name, method, suffix, auth, code, data string
		status, calls                          int
		p                                      store.Principal
		authErr, readErr                       error
		rows                                   []store.GlobalSetting
	}{
		{name: "administrator item redacts secrets", suffix: "/JWT_SECRET_SHARE", auth: "Bearer example", p: admin, status: 200, code: "000", calls: 1, data: `{"global_setting":` + setting + `}`, rows: []store.GlobalSetting{secret}},
		{name: "administrator list redacts secrets", auth: "Bearer example", p: admin, status: 200, code: "000", calls: 1, data: `{"global_settings":[` + setting + `],"settings":{"filter":null,"limit":25,"offset":0,"order":"asc","search":null,"search_column":null,"search_method":null,"sort_by":null,"total":1}}`, rows: []store.GlobalSetting{secret}},
		{name: "empty list has empty result and revision", auth: "Bearer example", p: admin, status: 200, code: "019", calls: 1, data: `{"global_settings":[],"settings":{"filter":null,"limit":25,"offset":0,"order":"asc","search":null,"search_column":null,"search_method":null,"sort_by":null,"total":0}}`},
		{name: "query credential is not accepted", suffix: "?token=example", status: 401, code: "177"},
		{name: "item requires bearer access", suffix: "/JWT_SECRET_SHARE", status: 401, code: "177"},
		{name: "list validates query before auth", suffix: "?search=JWT", status: 400, code: "066"},
		{name: "list requires admin", auth: "Bearer example", p: store.Principal{UserID: 8, Role: "user"}, status: 403, code: "186"},
		{name: "no principal with admin role but no user", suffix: "/JWT_SECRET_SHARE", auth: "Bearer example", p: store.Principal{Role: "admin"}, status: 403, code: "186"},
		{name: "revoked token", auth: "Bearer example", authErr: store.ErrTokenInvalid, status: 401, code: "167"},
		{name: "DB miss", suffix: "/NOT_A_SETTING", auth: "Bearer example", p: admin, status: 404, code: "215", calls: 1, readErr: store.ErrGlobalSettingNotFound},
		{name: "DB errors do not leak data", suffix: "/JWT_SECRET_SHARE", auth: "Bearer example", p: admin, status: 500, code: "332", calls: 1, readErr: errors.New("secret-marker"), rows: []store.GlobalSetting{secret}},
		{name: "patch not supported", method: http.MethodPatch, suffix: "/JWT_SECRET_SHARE", auth: "Bearer example", p: admin, status: 405, code: "226"},
		{name: "list cannot access value through search", suffix: "?search=JWT&search_column=value", auth: "Bearer example", p: admin, status: 400, code: "127"},
		{name: "list cannot sort by value", suffix: "?sort_by=value", auth: "Bearer example", p: admin, status: 400, code: "125"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &stubGlobalRead{stubSessions: stubSessions{p: tc.p, authErr: tc.authErr}, rows: tc.rows, err: tc.readErr}
			s, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			w := httptest.NewRecorder()
			r := httptest.NewRequest(tc.method, path+tc.suffix, nil)
			r.Header.Set("Authorization", tc.auth)
			s.ServeHTTP(w, r)
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			assertSessionItemJSON(t, env["data"], tc.data)
			cache := "no-store, no-cache, must-revalidate, max-age=0"
			if tc.status == 200 {
				cache = "private, no-store"
			}
			if repo.calls != tc.calls || (repo.calls > 0 && repo.principal != admin) ||
				w.Header().Get("Cache-Control") != cache || strings.Contains(w.Body.String(), "secret-marker") {
				t.Fatalf("unsafe or unexpected runtime response: calls=%d, headers=%v, status=%d", repo.calls, w.Header(), w.Code)
			}
			if tc.status == 200 && env["metadata"].(map[string]any)["revision"] != float64(24) {
				t.Fatal("missing runtime revision metadata")
			}
			if tc.status == 405 && w.Header().Get("Allow") != "GET" {
				t.Fatalf("unexpected Allow header: %v", w.Header())
			}
		})
	}
}

func TestGlobalSettingsReadBudget(t *testing.T) {
	const path = "/v1/global_settings"
	repo := &stubGlobalRead{stubSessions: stubSessions{p: store.Principal{UserID: 12, Role: "admin"}}, err: store.ErrGlobalSettingNotFound}
	s, err := newServer("", func() time.Time { return time.Unix(1_700_000_000, 0) }, repo)
	if err != nil {
		t.Fatal(err)
	}
	request := func(path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, path, nil)
		r.Header.Set("Authorization", "Bearer example")
		s.ServeHTTP(w, r)
		return w
	}
	for i := 0; i < 60; i++ {
		suffix := "/HLS_ENABLED"
		if i%2 == 0 {
			suffix = ""
		}
		checkSessionItemEnvelope(t, request(path+suffix), 404, "215")
	}
	checkSessionItemEnvelope(t, request("/v1/users/12/sessions"), 200, "019")
	w := request(path)
	checkSessionItemEnvelope(t, w, 429, "321")
	if repo.calls != 60 || w.Header().Get("Retry-After") != "2" || w.Header().Get("Cursed-Rate-Limit-Policy") != "60;w=60" {
		t.Fatalf("list and item must share their own 60-point budget: calls=%d headers=%v", repo.calls, w.Header())
	}
}

func TestParseRuntimeQuery(t *testing.T) {
	q, err := parseRuntimeQuery(url.Values{"limit": {"0", " 2 "}, "offset": {"3"}, "sort_by": {"'key',key"},
		"order": {"DESC"}, "search": {`jwt,"a,b"`}, "search_column": {"key"}}, []string{"key"}, []string{"key"})
	if err != nil {
		t.Fatal(err)
	}
	got := q.Settings(4)
	if got["total"] != 4 || got["limit"] != 2 || got["offset"] != 3 || got["order"] != "desc,desc" ||
		got["sort_by"] != "key,key" || got["search"] != "jwt,'a,b'" || got["search_method"] != "include,include" || got["search_column"] != "key,key" || got["filter"] != nil ||
		!q.Match(map[string]string{"key": "JWT-A,B"}) || q.Match(map[string]string{"key": "JWT-A"}) {
		t.Fatalf("unexpected settings or search: %v", got)
	}
	for query, code := range map[string]string{
		"filter=&limit=0": "153", "expand=foo": "351", "limit=256": "158", "offset=-1": "129", "sort_by=value": "125", "search=foo&search_column=value": "127",
		"search=foo&search_column=key,key": "300", "order=up": "066", "search=foo,,bar&search_column=key": "297",
	} {
		params, _ := url.ParseQuery(query)
		if _, err := parseRuntimeQuery(params, []string{"key"}, []string{"key"}); err == nil || err.Code != code {
			t.Errorf("query %q: expected %s, got %v", query, code, err)
		}
	}
}
