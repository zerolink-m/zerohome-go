package httpapi

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ connectionDeleteRepository = store.Store{}

type stubConnectionDelete struct {
	stubConnectionPatch
	ids       []int64
	outcomes  []error
	deletedID int64
	actor     store.Principal
	deletes   int
	deleteErr error
}

func (s *stubConnectionDelete) DeleteConnection(_ context.Context, p store.Principal, id int64) error {
	s.deletedID, s.actor = id, p
	s.deletes++
	return s.deleteErr
}

func TestConnectionDeleteWire(t *testing.T) {
	for _, tc := range []struct {
		name, path, role, token, code string
		status, calls                 int
		err                           error
	}{
		{"owner", "12?partial_allowed=bad", "user", "connection-token", "009", 200, 1, nil},
		{"admin", "12", "admin", "connection-token", "009", 200, 1, nil},
		{"invited guest", "12", "user", "connection-token", "189", 403, 1, store.ErrConnectionNotManageable},
		{"missing or invisible", "12", "user", "connection-token", "215", 404, 1, store.ErrConnectionNotFound},
		{"enabled or referenced", "12", "user", "connection-token", "307", 423, 1, store.ErrConnectionDeleteLocked},
		{"invalid principal", "12", "guest", "connection-token", "167", 401, 0, nil},
		{"query token cannot delete", "12?token=other", "user", "", "177", 401, 0, nil},
		{"invalid path", "11,12", "user", "connection-token", "269", 422, 0, nil},
		{"database error redacted", "12", "admin", "connection-token", "332", 500, 1, errors.New("SECRET")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := store.Principal{UserID: 8, Role: tc.role}
			repo := &stubConnectionDelete{deleteErr: tc.err}
			repo.p = p
			s, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			s.allowQuiescentConnectionDelete = true
			w := runSwitchWrite(s, http.MethodDelete, "/v1/connections/"+tc.path, `not a JSON envelope: SECRET`, tc.token)
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			if tc.status == 200 {
				assertSessionItemJSON(t, env["data"], `{"connection":{"id":12}}`)
			} else {
				assertSessionItemJSON(t, env["data"], `{}`)
			}
			if tc.code == "269" {
				path := env["error"].(map[string]any)["path"].(map[string]any)
				if path["connection_id"] == nil {
					t.Fatalf("wrong validation field: %v", path)
				}
			}
			if repo.deletes != tc.calls || tc.calls != 0 && (repo.actor != p || repo.deletedID != 12 || repo.gotToken != tc.token) {
				t.Fatalf("unexpected delete scope: %d calls, actor %+v, id %d", repo.deletes, repo.actor, repo.deletedID)
			}
			if w.Header().Get("Cache-Control") != "private, no-store" || strings.Contains(w.Body.String(), "SECRET") {
				t.Fatal("unsafe response caching or disclosure")
			}
		})
	}
}

func TestConnectionDeleteDispatchAndSharedLimit(t *testing.T) {
	const path, token = "/v1/connections/12", "connection-token"
	repo := &stubConnectionDelete{}
	repo.p = store.Principal{UserID: 8, Role: "user"}
	repo.row = store.ConnectionMetadata{ID: 12, UID: 8}
	s, err := newServer("", func() time.Time { return time.Unix(1_700_000_000, 0) }, repo)
	if err != nil {
		t.Fatal(err)
	}
	checkSessionItemEnvelope(t, runSwitchWrite(s, http.MethodDelete, path, "", token), 404, "217")
	const bulkPath = "/v1/connections/bulk/12"
	checkSessionItemEnvelope(t, runSwitchWrite(s, http.MethodDelete, bulkPath, "", token), 404, "217")
	s.allowQuiescentConnectionDelete = true
	for _, p := range []string{"/v1/connections", "/v1/connections/", "/v1/connections/bulk", bulkPath + "/other", path + "/state", path + "/open"} {
		checkSessionItemEnvelope(t, runSwitchWrite(s, http.MethodDelete, p, "", token), 404, "217")
	}
	w := runSwitchWrite(s, http.MethodDelete, "https://example.test"+path+"/?partial_allowed=false", "", token)
	if w.Code != http.StatusTemporaryRedirect || w.Header().Get("Location") != "https://example.test"+path+"?partial_allowed=false" || repo.deletes != 0 {
		t.Fatalf("unexpected redirect or repository call: %d %v calls=%d", w.Code, w.Header(), repo.deletes)
	}
	w = runSwitchWrite(s, http.MethodDelete, "https://example.test"+bulkPath+"/?partial_allowed=true", "", token)
	if w.Code != http.StatusTemporaryRedirect || w.Header().Get("Location") != "https://example.test"+bulkPath+"?partial_allowed=true" || repo.deletes != 0 {
		t.Fatalf("unexpected bulk redirect: %d %v calls=%d", w.Code, w.Header(), repo.deletes)
	}
	for i := 0; i < 9; i++ {
		checkSessionItemEnvelope(t, runSwitchWrite(s, http.MethodPatch, path, `{"data":{"connection":{}}}`, token), 200, "007")
	}
	checkSessionItemEnvelope(t, runSwitchWrite(s, http.MethodDelete, path, "", token), 200, "009")
	checkSessionItemEnvelope(t, runSwitchWrite(s, http.MethodDelete, path, "", token), 429, "321")
	checkSessionItemEnvelope(t, runSwitchWrite(s, http.MethodDelete, bulkPath, "{", token), 429, "321")
	if repo.deletes != 1 {
		t.Fatalf("delete was called %d times", repo.deletes)
	}
}

func (s *stubConnectionDelete) DeleteConnections(_ context.Context, p store.Principal, ids []int64, partial bool) ([]error, error) {
	s.actor, s.ids, s.partial = p, ids, partial
	s.deletes++
	return s.outcomes, s.deleteErr
}

func TestConnectionBulkDelete(t *testing.T) {
	const path, token = "/v1/connections/bulk/", "connection-token"
	const missing = `{"id":9,"error":{"error":"Соединение не найдено"}}`
	const locked = `{"id":4,"error":{"error":"Connection is outside the quiescent deletion scope"}}`
	large := make([]string, store.MaxConnectionBulk+1)
	for i := range large {
		large[i] = strconv.Itoa(i + 1)
	}
	for _, tc := range []struct {
		name, suffix, body, code, data string
		status                         int
		ids                            []int64
		partial, unauth                bool
		outcomes                       []error
		err                            error
	}{
		{name: "ordered distinct", suffix: "12,%2009,012", ids: []int64{12, 9}, outcomes: []error{nil, nil}, status: 200, code: "009", data: `{"connections":[{"id":12},{"id":9}]}`},
		{name: "atomic default", suffix: "12,9", ids: []int64{12, 9}, err: store.ErrConnectionNotFound, status: 404, code: "215"},
		{name: "body overrides query", suffix: "4,12,9?partial_allowed=bad", body: `{"data":{},"options":{"partial_allowed":true}}`, ids: []int64{4, 12, 9}, partial: true, outcomes: []error{store.ErrConnectionDeleteLocked, nil, store.ErrConnectionNotFound}, status: 200, code: "012", data: `{"connections":{"succeeded":[{"id":12}],"failed":[` + locked + `,` + missing + `]}}`},
		{name: "common cause", suffix: "9,09?partial_allowed=true", ids: []int64{9}, partial: true, outcomes: []error{store.ErrConnectionNotFound}, status: 404, code: "215", data: `{"connections":{"succeeded":[],"failed":[` + missing + `]}}`},
		{name: "mixed causes", suffix: "9,4?partial_allowed=yes", ids: []int64{9, 4}, partial: true, outcomes: []error{store.ErrConnectionNotFound, store.ErrConnectionDeleteLocked}, status: 422, code: "269", data: `{"connections":{"succeeded":[],"failed":[` + missing + `,` + locked + `]}}`},
		{name: "overflow remains numeric", suffix: "9,9223372036854775808?partial_allowed=1", ids: []int64{9, -1}, partial: true, outcomes: []error{nil, store.ErrConnectionNotFound}, status: 200, code: "012", data: `{"connections":{"succeeded":[{"id":9}],"failed":[{"id":9223372036854775808,"error":{"error":"Соединение не найдено"}}]}}`},
		{name: "database error", suffix: "9?partial_allowed=true", ids: []int64{9}, partial: true, err: errors.New("SECRET"), status: 500, code: "332"},
		{name: "envelope before auth", suffix: "x", body: `{`, unauth: true, status: 400, code: "063"},
		{name: "options before auth", suffix: "x?partial_allowed=bad", unauth: true, status: 400, code: "066"},
		{name: "auth before ids", suffix: "x", unauth: true, status: 401, code: "177"},
		{name: "bad ids", suffix: "9,,12", status: 422, code: "269"},
		{name: "limit", suffix: strings.Join(large, ","), status: 400, code: "132"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &stubConnectionDelete{outcomes: tc.outcomes}
			repo.p = store.Principal{UserID: 8, Role: "user"}
			repo.deleteErr = tc.err
			s, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			s.allowQuiescentConnectionDelete = true
			auth := token
			if tc.unauth {
				auth = ""
			}
			w := runSwitchWrite(s, http.MethodDelete, path+tc.suffix, tc.body, auth)
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			if tc.data == "" {
				tc.data = `{}`
			}
			assertSessionItemJSON(t, env["data"], tc.data)
			if w.Header().Get("Cache-Control") != "private, no-store" || strings.Contains(w.Body.String(), "SECRET") {
				t.Fatal("unsafe response")
			}
			if !slices.Equal(repo.ids, tc.ids) || repo.partial != tc.partial || tc.ids == nil && repo.deletes != 0 || tc.ids != nil && (repo.deletes != 1 || repo.actor != repo.p) {
				t.Fatalf("calls %d, ids %v, partial %v, actor %v", repo.deletes, repo.ids, repo.partial, repo.actor)
			}
		})
	}
}
