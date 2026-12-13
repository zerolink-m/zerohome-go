package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

type stubSessionItems struct {
	stubSessions
	rows             []store.Session
	deleted, missing []int64
	itemErr          error
	gotIDs           []int64
	gotPartial       bool
	gets, deletes    int
}

var _ sessionItemRepository = store.Store{}

func (s *stubSessionItems) GetSessionItems(_ context.Context, _ store.Principal, uid int64, ids []int64, _ time.Time) ([]store.Session, error) {
	s.gets++
	s.gotUID, s.gotIDs = uid, ids
	return s.rows, s.itemErr
}

func (s *stubSessionItems) DeleteSessionItems(_ context.Context, _ store.Principal, uid int64, ids []int64, partial bool, _ time.Time) ([]int64, []int64, error) {
	s.deletes++
	s.gotUID, s.gotIDs, s.gotPartial = uid, ids, partial
	return s.deleted, s.missing, s.itemErr
}

func TestSessionItemOperations(t *testing.T) {
	row := store.Session{ID: 7, UID: 11, UA: "Browser", IP: "::1", LastLogin: 20, LastSeen: 21, AddedAt: 10, UpdatedAt: 21}
	rowJSON := `{"id":7,"uid":11,"ua":"Browser","ip":"::1","last_login":20,"last_seen":21,"added_at":10,"updated_at":21}`
	missing := `{"error":"Сессия не найдена","path":{"id":{"error":"object not found","type":"int","value":99}}}`
	failed := `{"id":99,"error":` + missing + `}`
	for _, tc := range []struct {
		name, method, suffix, body string
		principal                  store.Principal
		rows                       []store.Session
		deleted, missing, ids      []int64
		itemErr                    error
		partial                    bool
		status                     int
		code, data, failure        string
	}{
		{name: "single", method: "GET", suffix: "/0_7.00", rows: []store.Session{row}, ids: []int64{7}, status: 200, code: "000", data: `{"session":` + rowJSON + `}`},
		{name: "admin bulk order and dedup", method: "GET", suffix: "/bulk/7,%202,07", principal: store.Principal{UserID: 12, Role: "admin"}, rows: []store.Session{row, {ID: 2, UID: 11}}, ids: []int64{7, 2}, status: 200, code: "000", data: `{"sessions":[` + rowJSON + `,{"id":2,"uid":11,"ua":"","ip":"","last_login":0,"last_seen":0,"added_at":0,"updated_at":0}]}`},
		{name: "foreign or absent session", method: "GET", suffix: "/99", ids: []int64{99}, status: 404, code: "215", failure: missing},
		{name: "missing in bulk is sorted with no returned matches", method: "GET", suffix: "/bulk/99,7,3,7", rows: []store.Session{row}, ids: []int64{99, 7, 3}, status: 404, code: "215", failure: `{"error":"Сессии не найдены","path":{"ids":{"error":"objects not found","value":"3,99"}}}`},
		{name: "missing user", method: "GET", suffix: "/7", ids: []int64{7}, itemErr: store.ErrUserNotFound, status: 404, code: "215", failure: `{"error":"Пользователь не найден","path":{"user_id":{"error":"object not found","type":"int","value":11}}}`},
		{name: "forbidden user", method: "GET", suffix: "/7", principal: store.Principal{UserID: 12, Role: "user"}, status: 403, code: "189", failure: `{"error":"Доступ к чужим сессиям запрещён"}`},
		{name: "single revoke ignores partial flag", method: "DELETE", suffix: "/7?partial_allowed=true", body: `{"data":{}}`, deleted: []int64{7}, ids: []int64{7}, status: 200, code: "009", data: `{"session":{"id":7}}`},
		{name: "all deleted is a plain list even in partial mode", method: "DELETE", suffix: "/bulk/7,3,07?partial_allowed=YES", deleted: []int64{7, 3}, ids: []int64{7, 3}, partial: true, status: 200, code: "009", data: `{"sessions":[{"id":7},{"id":3}]}`},
		{name: "atomic missing overrides enabled query", method: "DELETE", suffix: "/bulk/7,99?partial_allowed=true", body: `{"data":{},"options":{"partial_allowed":false}}`, missing: []int64{99}, ids: []int64{7, 99}, status: 404, code: "215", failure: missing},
		{name: "body option overrides invalid query", method: "DELETE", suffix: "/bulk/7,99?partial_allowed=x", body: `{"data":{},"options":{"partial_allowed":true}}`, deleted: []int64{7}, missing: []int64{99}, ids: []int64{7, 99}, partial: true, status: 200, code: "012", data: `{"sessions":{"succeeded":[{"id":7}],"failed":[` + failed + `]}}`},
		{name: "all failed partial", method: "DELETE", suffix: "/bulk/99?partial_allowed=0&partial_allowed=on", missing: []int64{99}, ids: []int64{99}, partial: true, status: 404, code: "215", data: `{"sessions":{"succeeded":[],"failed":[` + failed + `]}}`, failure: `{"error":"Сессия не найдена"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.principal.UserID == 0 {
				tc.principal = store.Principal{UserID: 11, Role: "user"}
			}
			repo := &stubSessionItems{stubSessions: stubSessions{p: tc.principal}, rows: tc.rows, deleted: tc.deleted, missing: tc.missing, itemErr: tc.itemErr}
			h, err := NewWithSessions("", repo)
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest(tc.method, "/v1/users/11/sessions"+tc.suffix, strings.NewReader(tc.body))
			r.Header.Set("Authorization", "Bearer example")
			r.Header.Set("Content-Type", "application/json; charset=utf-8")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			assertSessionItemJSON(t, env["data"], tc.data)
			assertSessionItemJSON(t, env["error"], tc.failure)
			if !slices.Equal(repo.gotIDs, tc.ids) || repo.gotPartial != tc.partial || repo.gotToken != "example" || (tc.ids != nil && repo.gotUID != 11) {
				t.Fatalf("unexpected repository inputs: uid %d ids %v partial %v token %q", repo.gotUID, repo.gotIDs, repo.gotPartial, repo.gotToken)
			}
		})
	}
}

func TestSessionItemRequestErrors(t *testing.T) {
	var lots []string
	for i := 1; i <= 101; i++ {
		lots = append(lots, strconv.Itoa(i))
	}
	for _, tc := range []struct {
		name, method, path, body, media, code, errorJSON string
		status                                           int
		noAuth                                           bool
	}{
		{name: "missing token before path", method: "GET", path: "/bad/sessions/wrong", status: 401, code: "177", noAuth: true},
		{name: "invalid typed path fields together", method: "GET", path: "/bad/sessions/wrong", status: 422, code: "269", errorJSON: `{"error":"Request validation failed","path":{"user_id":{"error":"Input should be a valid integer, unable to parse string as an integer","type":"int","actual_type":"string","value":"bad"},"id":{"error":"Input should be a valid integer, unable to parse string as an integer","type":"int","actual_type":"string","value":"wrong"}}}`},
		{name: "absent bulk position", method: "GET", path: "/11/sessions/bulk/7,,9", status: 422, code: "269", errorJSON: `{"error":"Some path parameters are invalid","path":{"ids":{"error":"must be a comma-separated list of integers","type":"string","value":"7,,9"}}}`},
		{name: "bulk too many distinct IDs", method: "GET", path: "/11/sessions/bulk/" + strings.Join(lots, ",") + ",01", status: 400, code: "132", errorJSON: `{"error":"At most 100 ids per bulk request","path":{"ids":{"error":"too many ids","max_length":100,"actual_length":101}}}`},
		{name: "single delete checks query", method: "DELETE", path: "/11/sessions/7?partial_allowed=", status: 400, code: "066", errorJSON: `{"error":"Invalid query parameters","query":{"partial_allowed":{"error":"must be a boolean","type":"bool","value":""}}}`},
		{name: "semicolon in query value is not ignored", method: "DELETE", path: "/11/sessions/7?partial_allowed=false;unused=1", status: 400, code: "066", errorJSON: `{"error":"Invalid query parameters","query":{"partial_allowed":{"error":"must be a boolean","type":"bool","value":"false;unused=1"}}}`},
		{name: "non JSON", method: "DELETE", path: "/11/sessions/7", body: "{}", media: "text/plain; charset=utf-8", status: 415, code: "264", errorJSON: `{"error":"Content-Type must be application/json","headers":{"Content-Type":{"error":"must be application/json","type":"string","value":"text/plain"}}}`},
		{name: "bad JSON", method: "DELETE", path: "/11/sessions/7", body: "{} {}", media: "application/json", status: 400, code: "063", errorJSON: `{"error":"Invalid JSON body"}`},
		{name: "body not an object", method: "DELETE", path: "/11/sessions/7", body: `[]`, media: "application/json", status: 422, code: "269", errorJSON: `{"error":"Request body must be an object","fields":{"data":{"error":"is required","required":true,"type":"object"}}}`},
		{name: "null data", method: "DELETE", path: "/11/sessions/7", body: `{"data":null}`, media: "application/json", status: 422, code: "269", errorJSON: `{"error":"Some fields are invalid","fields":{"data":{"error":"is required","required":true,"type":"object"}}}`},
		{name: "partial must be boolean", method: "DELETE", path: "/11/sessions/bulk/7?partial_allowed=true", body: `{"data":{},"options":{"partial_allowed":"true"}}`, media: "application/json", status: 422, code: "269", errorJSON: `{"error":"Some fields are invalid","fields":{"options":{"error":"nested validation failed","nested":{"partial_allowed":{"error":"type mismatch","type":"bool","actual_type":"string"}}}}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &stubSessionItems{stubSessions: stubSessions{p: store.Principal{UserID: 11}}}
			h, err := NewWithSessions("", repo)
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest(tc.method, "/v1/users"+tc.path, strings.NewReader(tc.body))
			if !tc.noAuth {
				r.Header.Set("Authorization", "Bearer example")
			}
			r.Header.Set("Content-Type", tc.media)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			assertSessionItemJSON(t, env["data"], "")
			if tc.errorJSON != "" {
				assertSessionItemJSON(t, env["error"], tc.errorJSON)
			}
			if repo.gets != 0 || repo.deletes != 0 || tc.noAuth && w.Header().Get("WWW-Authenticate") != "Bearer" {
				t.Fatalf("unexpected operation or headers: %d, %d, %v", repo.gets, repo.deletes, w.Header())
			}
		})
	}
}

func checkSessionItemEnvelope(t *testing.T, w *httptest.ResponseRecorder, status int, code string) map[string]any {
	t.Helper()
	var env map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil || len(env) != 5 || env["code"] != code || w.Code != status || w.Header().Get("Content-Type") != "application/json" || w.Header().Get("Cursed-Code") != "" {
		t.Fatalf("want status %d code %s; got status %d: %s (%v)", status, code, w.Code, w.Body, err)
	}
	meta, ok := env["metadata"].(map[string]any)
	if !ok || meta["request_id"] != w.Header().Get("Cursed-Request-Id") || meta["cursed_version"] != CursedVersion {
		t.Fatalf("unexpected metadata: %#v", env["metadata"])
	}
	return env
}

func assertSessionItemJSON(t *testing.T, got any, wantJSON string) {
	t.Helper()
	if wantJSON == "" {
		wantJSON = "{}"
	}
	var want any
	if err := json.Unmarshal([]byte(wantJSON), &want); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %s (%v)", got, wantJSON, err)
	}
}

func TestSessionItemTrailingSlashRedirect(t *testing.T) {
	repo := &stubSessionItems{}
	h, err := NewWithSessions("", repo)
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodDelete, "https://example.com/v1/users/11/sessions/bulk/7%2C9/?partial_allowed=true", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 307 || w.Header().Get("Cursed-Code") != "055" || w.Body.Len() != 0 ||
		w.Header().Get("Location") != "https://example.com/v1/users/11/sessions/bulk/7%2C9?partial_allowed=true" || repo.deletes != 0 {
		t.Fatalf("unexpected redirect response: %d %v %s", w.Code, w.Header(), w.Body)
	}
}

func TestSessionItemBudgets(t *testing.T) {
	repo := &stubSessionItems{stubSessions: stubSessions{p: store.Principal{UserID: 11}}, rows: []store.Session{{ID: 7, UID: 11}}, deleted: []int64{7}}
	h, err := newServer("", func() time.Time { return time.Unix(1_700_000_000, 0) }, repo)
	if err != nil {
		t.Fatal(err)
	}
	request := func(method, path string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, "/v1/users/11/sessions"+path, nil)
		r.Header.Set("Authorization", "Bearer example")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	for i := range 20 {
		path := "/7"
		if i%2 == 0 {
			path = "/bulk/7"
		}
		checkSessionItemEnvelope(t, request(http.MethodDelete, path), 200, "009")
	}
	w := request(http.MethodDelete, "/7")
	checkSessionItemEnvelope(t, w, 429, "321")
	if w.Header().Get("Cursed-Rate-Limit-Limit") != "20" || w.Header().Get("Retry-After") != "4" {
		t.Fatalf("write budget headers: %v", w.Header())
	}
	for range 59 {
		checkSessionItemEnvelope(t, request(http.MethodGet, "/7"), 200, "000")
	}
	checkSessionItemEnvelope(t, request(http.MethodGet, ""), 200, "019")
	checkSessionItemEnvelope(t, request(http.MethodGet, "/bulk/7"), 429, "321")
}
