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
		{http.MethodDelete, "/v1/switches/bulk/2"}, {http.MethodOptions, "/v1/switches"},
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
