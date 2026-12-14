package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ switchReadRepository = store.Store{}

type stubSwitchRead struct {
	stubSessions
	listCalls, bulkCalls int
	principal            store.Principal
	q                    store.RuntimeQuery
	ids                  []int64
	rows                 []store.SwitchMetadata
	total                int
	err                  error
}

func (s *stubSwitchRead) ListSwitches(_ context.Context, p store.Principal, q store.RuntimeQuery) ([]store.SwitchMetadata, int, error) {
	s.listCalls++
	s.principal, s.q = p, q
	return s.rows, s.total, s.err
}

func (s *stubSwitchRead) GetSwitches(_ context.Context, p store.Principal, ids []int64) ([]store.SwitchMetadata, error) {
	s.bulkCalls++
	s.principal, s.ids = p, ids
	return s.rows, s.err
}

func dispatchSwitchRead(s *server, r *http.Request) (*httptest.ResponseRecorder, bool) {
	info := requestInfo{id: "test", start: s.now(), overrides: make(http.Header)}
	r = r.WithContext(context.WithValue(r.Context(), requestKey{}, info))
	w := httptest.NewRecorder()
	return w, s.serveSwitchRead(&responseWriter{ResponseWriter: w, info: info, now: s.now}, r)
}

func TestSwitchReadCollection(t *testing.T) {
	p := store.Principal{UserID: 7, Role: "user"}
	repo := &stubSwitchRead{stubSessions: stubSessions{p: p}, total: 3}
	s, err := newServer("", time.Now, repo)
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodGet, `/v1/switches?limit=999&limit=1&offset=3&sort_by=name,id&order=DESC&search=%27A;B%22C%27,1_2&search_column=name,enabled&search_method=starts,equals`, nil)
	r.Header.Set("Authorization", "Bearer switch-test")
	w, handled := dispatchSwitchRead(s, r)
	if !handled {
		t.Fatal("collection not handled")
	}
	env := checkSessionItemEnvelope(t, w, 200, "019")
	assertSessionItemJSON(t, env["data"], `{"switches":[],"settings":{"total":3,"limit":1,"offset":3,"order":"desc,desc","sort_by":"name,id","search":"'A;B\"C',1_2","search_column":"name,enabled","search_method":"starts,equals","filter":null}}`)
	if repo.listCalls != 1 || repo.principal != p || repo.gotToken != "switch-test" || len(repo.q.Search) != 2 {
		t.Fatalf("unexpected repository call: %+v", repo)
	}
	if value, ok := repo.q.Search[1].Integer(); !ok || value != 12 {
		t.Fatalf("numeric equality was not coerced: %v, %v", value, ok)
	}
}

func TestSwitchReadErrorsAndBulk(t *testing.T) {
	var ids []string
	for i := 1; i <= 101; i++ {
		ids = append(ids, strconv.Itoa(i))
	}
	for _, tc := range []struct {
		path, token, code  string
		status, list, bulk int
		rows               []store.SwitchMetadata
		err                error
	}{
		{path: "?token=query", code: "177", status: 401},
		{path: "?filter=ignored", code: "153", status: 400},
		{path: "?expand=children", code: "351", status: 501},
		{path: "?sort_by=control_metadata", code: "125", status: 400},
		{path: "?search=x&search_column=notify", code: "127", status: 400},
		{path: "?limit=256", code: "158", status: 400},
		{path: "?search=x&search_column=state&search_method=equals", code: "177", status: 401},
		{path: "?search=x&search_column=state&search_method=equals", token: "Bearer example", code: "066", status: 400},
		{path: "/bulk/2,,1", token: "Bearer example", code: "269", status: 422},
		{path: "/bulk/" + strings.Join(ids, ","), token: "Bearer example", code: "132", status: 400},
		{path: "/bulk/2,0002,1?partial_allowed=true", token: "Bearer example", code: "000", status: 200, bulk: 1, rows: []store.SwitchMetadata{{ID: 2}, {ID: 1}}},
		{path: "/bulk/2,1?partial_allowed=true", token: "Bearer example", code: "215", status: 404, bulk: 1, err: store.ErrSwitchNotFound},
		{path: "/bulk/2,1?partial_allowed=true", token: "Bearer example", code: "215", status: 404, bulk: 1, rows: []store.SwitchMetadata{{ID: 2}}},
	} {
		t.Run(tc.code+"/"+tc.path, func(t *testing.T) {
			repo := &stubSwitchRead{stubSessions: stubSessions{p: store.Principal{UserID: 7, Role: "user"}}, rows: tc.rows, err: tc.err}
			s, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest(http.MethodGet, "/v1/switches"+tc.path, nil)
			r.Header.Set("Authorization", tc.token)
			w, handled := dispatchSwitchRead(s, r)
			if !handled {
				t.Fatal("request not handled")
			}
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			if repo.listCalls != tc.list || repo.bulkCalls != tc.bulk {
				t.Fatalf("list=%d, bulk=%d", repo.listCalls, repo.bulkCalls)
			}
			if tc.bulk != 0 && !slices.Equal(repo.ids, []int64{2, 1}) {
				t.Fatalf("unexpected bulk IDs: %v", repo.ids)
			}
			if tc.code == "215" {
				assertSessionItemJSON(t, env["data"], `{}`)
				assertSessionItemJSON(t, env["error"], `{"error":"Устройство не найдено"}`)
			}
			if _, present := env["data"].(map[string]any)["settings"]; tc.code == "000" && present {
				t.Fatal("bulk read must not include list settings")
			}
		})
	}
}

func TestSwitchReadDispatchAndSharedBudget(t *testing.T) {
	repo := &stubSwitchRead{stubSessions: stubSessions{p: store.Principal{UserID: 7, Role: "user"}}}
	s, err := newServer("", func() time.Time { return time.Unix(1_700_000_000, 0) }, repo)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/v1/switches/2"}, {http.MethodGet, "/v1/switches/2/state"},
		{http.MethodPost, "/v1/switches/2/open"}, {http.MethodPost, "/v1/switches"},
		{http.MethodDelete, "/v1/switches/bulk/2"}, {http.MethodOptions, "/v1/switches/2"},
	} {
		if _, handled := dispatchSwitchRead(s, httptest.NewRequest(tc.method, tc.path, nil)); handled {
			t.Fatalf("switch read intercepted %s %s", tc.method, tc.path)
		}
	}
	w, handled := dispatchSwitchRead(s, httptest.NewRequest(http.MethodGet, "https://example.com/v1/switches/?limit=2", nil))
	if !handled || w.Code != http.StatusTemporaryRedirect || w.Header().Get("Location") != "https://example.com/v1/switches?limit=2" {
		t.Fatalf("unexpected redirect: %v %d %v", handled, w.Code, w.Header())
	}
	for i := 0; i < 60; i++ {
		r := httptest.NewRequest(http.MethodGet, "/v1/switches", nil)
		r.Header.Set("Authorization", "Bearer example")
		w, _ := dispatchSwitchRead(s, r)
		checkSessionItemEnvelope(t, w, 200, "019")
	}
	w, _ = dispatchSwitchRead(s, httptest.NewRequest(http.MethodGet, "/v1/switches/bulk/2", nil))
	checkSessionItemEnvelope(t, w, 429, "321")
	if repo.listCalls != 60 || repo.bulkCalls != 0 || w.Header().Get("Retry-After") == "" {
		t.Fatalf("unexpected budget behavior: calls=%d/%d headers=%v", repo.listCalls, repo.bulkCalls, w.Header())
	}
}

var _ switchItemRepository = store.Store{}

type stubSwitchItem struct {
	stubSwitchRead
	shareErr       error
	checks, shared int
}

func (s *stubSwitchItem) CheckShareAccess(_ context.Context, id int64, scope store.ShareScope) error {
	s.checks++
	if id != 7 || scope != tuyaTestScope {
		return store.ErrShareNotFound
	}
	return s.shareErr
}

func (s *stubSwitchItem) ReadSharedSwitch(_ context.Context, id int64) (store.SwitchMetadata, error) {
	s.shared++
	if id != 42 || len(s.rows) == 0 {
		return store.SwitchMetadata{}, store.ErrSwitchNotFound
	}
	return s.rows[0], s.err
}

func TestSwitchReadItem(t *testing.T) {
	share := tuyaTestShare(t, tuyaTestScope, 1100)
	expired := tuyaTestShare(t, tuyaTestScope, 1000)
	p := store.Principal{UserID: 7, Role: "user"}
	one := int64(1)
	row := store.SwitchMetadata{ID: 42, Owner: 7, Name: "Door", Notify: &one, ControlMetadata: []byte(`{"private":true}`), LastUsed: &one, LastUsedBy: &one, Children: []store.SwitchMetadata{{ID: 43, Owner: 8}}}
	for _, tc := range []struct {
		name, path, auth, code       string
		status, bulk, checks, shared int
		authErr, shareErr, readErr   error
	}{
		{name: "invalid path before auth", path: "bad", status: 422, code: "269"},
		{name: "missing", path: "42", status: 401, code: "177"},
		{name: "bad header wins", path: "42?token=" + share, auth: "Bearer bad", status: 401, code: "167"},
		{name: "session wins", path: "4_2.0?token=" + share, auth: "Bearer " + localHLSTestSession, status: 200, code: "000", bulk: 1},
		{name: "query session", path: "42?token=" + dashShareAccessFixture(localHLSTestSession), auth: "Basic test", status: 200, code: "000", bulk: 1},
		{name: "expired session", path: "42?token=" + share, auth: "Bearer " + localHLSTestSession, authErr: store.ErrTokenExpired, status: 401, code: "170"},
		{name: "UA mismatch", path: "42", auth: "Bearer " + localHLSTestSession, authErr: store.ErrUserAgentMismatch, status: 401, code: "167"},
		{name: "invisible", path: "42", auth: "Bearer " + localHLSTestSession, status: 404, code: "215", bulk: 1, readErr: store.ErrSwitchNotFound},
		{name: "share header", path: "42", auth: "Bearer " + share, status: 200, code: "000", checks: 1, shared: 1},
		{name: "share query", path: "42?token=bad&token=" + dashShareAccessFixture(share), auth: "Bearer   ", status: 200, code: "000", checks: 1, shared: 1},
		{name: "dashed header", path: "42", auth: "Bearer " + dashShareAccessFixture(share), status: 401, code: "167"},
		{name: "wrong device", path: "43?token=" + share, status: 401, code: "167"},
		{name: "wrong type", path: "42", auth: "Bearer " + tuyaTestShare(t, store.ShareScope{Type: "stream", DeviceType: "cams", DeviceID: 42}, 1100), status: 401, code: "167"},
		{name: "expired share", path: "42?token=" + expired, status: 401, code: "170"},
		{name: "revoked", path: "42?token=" + share, shareErr: store.ErrShareNotFound, status: 401, code: "167", checks: 1},
		{name: "deleted switch", path: "42?token=" + share, readErr: store.ErrSwitchNotFound, status: 404, code: "215", checks: 1, shared: 1},
		{name: "failed lookup", path: "42?token=" + share, shareErr: store.ErrNoDB, status: 500, code: "332", checks: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &stubSwitchItem{shareErr: tc.shareErr}
			repo.p, repo.authErr, repo.err, repo.rows = p, tc.authErr, tc.readErr, []store.SwitchMetadata{row}
			s, err := newServer("test", func() time.Time { return localHLSTestNow }, repo)
			if err != nil {
				t.Fatal(err)
			}
			s.authConfig.ShareSecret = shareAccessTestSecret
			r := httptest.NewRequest(http.MethodGet, "/v1/switches/"+tc.path, nil)
			r.Header.Set("Authorization", tc.auth)
			r.Header.Set("User-Agent", "switch-agent")
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			if repo.bulkCalls != tc.bulk || repo.checks != tc.checks || repo.shared != tc.shared || repo.listCalls != 0 || w.Header().Get("Cache-Control") != "private, no-store" {
				t.Fatalf("calls %d/%d/%d, headers %v", repo.bulkCalls, repo.checks, repo.shared, w.Header())
			}
			if tc.status != 200 {
				return
			}
			if tc.shared != 0 {
				assertSessionItemJSON(t, env["data"], `{"switch":{"id":42,"owner":7,"name":"Door","enabled":0,"control_protocol":null,"state":0,"state_updated_at":0,"last_used":null,"last_used_by":null,"updated_at":0,"added_at":0,"children":null}}`)
			} else if repo.principal != p || !slices.Equal(repo.ids, []int64{42}) || repo.gotUA != "switch-agent" || repo.gotToken != localHLSTestSession || !strings.Contains(w.Body.String(), `"children":[{"id":43`) || !strings.Contains(w.Body.String(), `"control_metadata":{"private":true}`) {
				t.Fatalf("unexpected session projection: %s", w.Body)
			}
		})
	}
}

func TestSwitchReadStoredStateOnly(t *testing.T) {
	protocol := "tuya_local"
	repo := &stubSwitchItem{}
	repo.p = store.Principal{UserID: 7, Role: "user"}
	repo.rows = []store.SwitchMetadata{{ID: 42, Owner: 7, Enabled: 1, ControlProtocol: &protocol, State: 1, StateUpdatedAt: 123}}
	s, err := newServer("test", func() time.Time { return localHLSTestNow }, repo)
	if err != nil {
		t.Fatal(err)
	}
	const path = "/v1/switches/42"
	request := func(method, suffix, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path+suffix, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+localHLSTestSession)
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		return w
	}
	w := request(http.MethodGet, "", "")
	checkSessionItemEnvelope(t, w, 200, "000")
	if !strings.Contains(w.Body.String(), `"state":1,"state_updated_at":123`) {
		t.Fatalf("expected stored observation: %s", w.Body)
	}
	for _, tc := range []struct{ method, suffix, body string }{
		{http.MethodGet, "/state", ""},
		{http.MethodPost, "/state", ""},
		{http.MethodPost, "/state", `{"data":{"state":{"state":0}}}`},
		{http.MethodPost, "/state", `{"data":{"state":{"state":1}}}`},
		{http.MethodPost, "/open", ""},
	} {
		checkSessionItemEnvelope(t, request(tc.method, tc.suffix, tc.body), 404, "217")
	}
	if repo.bulkCalls != 1 || repo.shared != 0 {
		t.Fatal("an action was dispatched as a read")
	}
}

func TestSwitchReadItemBudget(t *testing.T) {
	s, err := newServer("test", func() time.Time { return localHLSTestNow }, &stubSwitchItem{})
	if err != nil {
		t.Fatal(err)
	}
	get := func(path string) *httptest.ResponseRecorder {
		w, handled := dispatchSwitchRead(s, httptest.NewRequest(http.MethodGet, path, nil))
		if !handled {
			t.Fatal(path)
		}
		return w
	}
	if w := get("/v1/switches/42/"); w.Code != 307 {
		t.Fatalf("redirect: %d", w.Code)
	}
	for i := 0; i < 300; i++ {
		checkSessionItemEnvelope(t, get("/v1/switches/42"), 401, "177")
	}
	checkSessionItemEnvelope(t, get("/v1/switches/43"), 429, "321")
	checkSessionItemEnvelope(t, get("/v1/switches"), 401, "177")
}
