package httpapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ connectionReadRepository = store.Store{}

type stubConnectionRead struct {
	stubSessions
	rows              []store.ConnectionMetadata
	total             int
	err               error
	q                 store.RuntimeQuery
	filter            *store.ConnectionFilter
	ids               []int64
	listed, retrieved int
}

func (s *stubConnectionRead) ListConnections(_ context.Context, _ store.Principal, q store.RuntimeQuery, filter *store.ConnectionFilter) ([]store.ConnectionMetadata, int, error) {
	s.listed++
	s.q, s.filter = q, filter
	return s.rows, s.total, s.err
}

func (s *stubConnectionRead) GetConnections(_ context.Context, _ store.Principal, ids []int64) ([]store.ConnectionMetadata, error) {
	s.retrieved++
	s.ids = ids
	return s.rows, s.err
}

func connectionRequest(s *server, path, auth string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodGet, "/v1/connections"+path, nil)
	if auth != "" {
		r.Header.Set("Authorization", auth)
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func TestConnectionReadViewsAndRedaction(t *testing.T) {
	secret := "provider-error-with-credential"
	rows := []store.ConnectionMetadata{
		{ID: 2, UID: 7, Provider: "tuya_cloud", Meta: map[string]json.RawMessage{"access_id": json.RawMessage(`"aid"`), "access_secret": json.RawMessage(`"tuya-secret"`)}},
		{ID: 1, UID: 8, Provider: "ufanet-smart-home", Meta: map[string]json.RawMessage{"contract": json.RawMessage(`"00123"`), "password": json.RawMessage(`"ufanet-secret"`)}, LastSyncError: &secret},
	}
	encoded := base64.RawURLEncoding.EncodeToString([]byte("id IN [1, 2]"))
	const auth = "Bearer view"
	for _, tc := range []struct {
		name, path, key string
		ids             []int64
		rows            []store.ConnectionMetadata
		count           int
	}{
		{"list", "?filter=" + encoded + "&sort_by=name,id&order=DESC&limit=2&search=A,1_2&search_column=name,enabled&search_method=starts,equals", "connections", nil, rows, 2},
		{"item", "/1", "connection", []int64{1}, rows[1:], 1},
		{"bulk", "/bulk/2,%20002%20,1?partial_allowed=true", "connections", []int64{2, 1}, rows, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &stubConnectionRead{stubSessions: stubSessions{p: store.Principal{UserID: 7, Role: "user"}}, rows: tc.rows, total: 3}
			s, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			w := connectionRequest(s, tc.path, auth)
			env := checkSessionItemEnvelope(t, w, 200, "000")
			if w.Header().Get("Cache-Control") != "private, no-store" || repo.gotToken != "view" || !slices.Equal(repo.ids, tc.ids) {
				t.Fatalf("cache/token/ids: %q, %q, %v", w.Header().Get("Cache-Control"), repo.gotToken, repo.ids)
			}
			data := env["data"].(map[string]any)
			var actual []any
			if tc.key == "connection" {
				actual = []any{data[tc.key]}
			} else {
				actual = data[tc.key].([]any)
			}
			if len(actual) != tc.count {
				t.Fatalf("returned %d rows, want %d", len(actual), tc.count)
			}
			for i, v := range actual {
				m := v.(map[string]any)
				if m["id"] != float64(tc.rows[i].ID) || m["last_sync_error"] != nil {
					t.Fatalf("unexpected view: %#v", m)
				}
				if tc.rows[i].UID == 7 {
					assertSessionItemJSON(t, m["meta"], `{"access_id":"aid","endpoint":null,"tuya_uid":null}`)
				} else {
					assertSessionItemJSON(t, m["meta"], `{}`)
				}
			}
			if tc.name == "list" {
				assertSessionItemJSON(t, data["settings"], `{"total":3,"limit":2,"offset":0,"order":"desc,desc","sort_by":"name,id","search":"A,1_2","search_column":"name,enabled","search_method":"starts,equals","filter":"`+encoded+`"}`)
				if n, ok := repo.q.Search[1].Integer(); n != 12 || !ok || repo.filter.Echo() != encoded {
					t.Fatalf("unexpected parsed query: %#v", repo.q)
				}
				w = connectionRequest(s, "?sort_by=name,id", auth)
				checkSessionItemEnvelope(t, w, 200, "000")
				if len(repo.q.Sort) != 1 || repo.q.Sort[0].Field != "name" {
					t.Fatalf("implicit order applies to the first sort field only: %#v", repo.q.Sort)
				}
			} else if _, exists := data["settings"]; exists {
				t.Fatal("item/bulk must not have list settings")
			}
		})
	}
}

func TestConnectionReadErrorsAndBudget(t *testing.T) {
	repo := &stubConnectionRead{stubSessions: stubSessions{p: store.Principal{UserID: 7, Role: "user"}}}
	s, err := newServer("", func() time.Time { return time.Unix(1_700_000_000, 0) }, repo)
	if err != nil {
		t.Fatal(err)
	}
	const auth = "Bearer view"
	var ids []string
	for i := 1; i <= 51; i++ {
		ids = append(ids, strconv.Itoa(i))
	}
	privateFilter := base64.RawURLEncoding.EncodeToString([]byte("meta == 'private'"))
	cases := []struct {
		path, auth, code string
		status           int
	}{
		{"?limit=999", "", "177", 401},
		{"?sort_by=meta", auth, "125", 400},
		{"?search=x&search_column=last_sync_error", auth, "127", 400},
		{"?search=x&search_column=enabled&search_method=equals", auth, "066", 400},
		{"?filter=" + privateFilter, auth, "066", 400},
		{"?filter=x&filter=y", auth, "066", 400},
		{"?partial_allowed=true", auth, "153", 400},
		{"/bad", auth, "269", 422},
		{"/bulk/1,,2", auth, "269", 422},
		{"/bulk/" + strings.Join(ids, ","), auth, "132", 400},
	}
	for _, tc := range cases {
		checkSessionItemEnvelope(t, connectionRequest(s, tc.path, tc.auth), tc.status, tc.code)
	}
	if repo.listed != 0 || repo.retrieved != 0 {
		t.Fatalf("rejected requests reached the store: %d / %d", repo.listed, repo.retrieved)
	}
	repo.rows = []store.ConnectionMetadata{{ID: 1}}
	w := connectionRequest(s, "/bulk/1,2", auth)
	env := checkSessionItemEnvelope(t, w, 404, "215")
	assertSessionItemJSON(t, env["data"], `{}`)
	assertSessionItemJSON(t, env["error"], `{"error":"Соединение не найдено"}`)
	repo.rows = nil
	for i := len(cases) + 1; i < 60; i++ {
		w = connectionRequest(s, "?offset=2", auth)
		checkSessionItemEnvelope(t, w, 200, "019")
	}
	w = connectionRequest(s, "/1", auth)
	checkSessionItemEnvelope(t, w, 429, "321")
	if w.Header().Get("Retry-After") == "" {
		t.Fatal("missing Retry-After")
	}
	w = connectionRequest(s, "/?limit=2", auth)
	if w.Code != 307 || !strings.HasSuffix(w.Header().Get("Location"), "/v1/connections?limit=2") {
		t.Fatalf("unexpected trailing slash redirect: %d %v", w.Code, w.Header())
	}
	for _, r := range []*http.Request{
		httptest.NewRequest("POST", "/v1/connections", nil), httptest.NewRequest("GET", "/v1/connections/1/sync", nil),
	} {
		if s.serveConnectionRead(httptest.NewRecorder(), r) {
			t.Fatalf("unexpected read dispatch: %s %s", r.Method, r.URL.Path)
		}
	}
}
