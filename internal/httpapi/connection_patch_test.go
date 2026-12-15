package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ connectionPatchRepository = store.Store{}

type stubConnectionPatch struct {
	stubSessions
	edits     []store.ConnectionEdit
	partial   bool
	results   []store.ConnectionPatchResult
	patch     store.ConnectionPatch
	principal store.Principal
	id        int64
	calls     int
	row       store.ConnectionMetadata
	changed   bool
	err       error
}

func (s *stubConnectionPatch) PatchConnection(_ context.Context, p store.Principal, id int64, patch store.ConnectionPatch, _ time.Time) (store.ConnectionMetadata, bool, error) {
	s.calls++
	s.principal, s.id, s.patch = p, id, patch
	return s.row, s.changed, s.err
}

func (s *stubConnectionPatch) PatchConnections(_ context.Context, p store.Principal, edits []store.ConnectionEdit, partial bool, _ time.Time) ([]store.ConnectionPatchResult, error) {
	s.calls++
	s.principal, s.edits, s.partial = p, edits, partial
	return s.results, s.err
}

func connectionPatchRequest(s *server, path, body, auth string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPatch, "/v1/connections"+path, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	if auth != "" {
		r.Header.Set("Authorization", auth)
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func TestConnectionPatchWire(t *testing.T) {
	const (
		empty = `{"data":{"connection":{}}}`
		good  = `{"data":{"connection":{"name":"  Café  "}}}`
		auth  = "Bearer view"
	)
	name := "  Café  "
	boundary := strings.Repeat("🔑", 255)
	for _, tc := range []struct {
		label, path, body, code string
		status                  int
		patch                   *store.ConnectionPatch
		admin, noAuth, wrongUID bool
		repoErr                 error
		fields                  []string
	}{
		{label: "owner rename", path: "/7", body: good, code: "002", status: 200, patch: &store.ConnectionPatch{Name: &name}},
		{label: "admin rename", path: "/7", body: good, code: "002", status: 200, patch: &store.ConnectionPatch{Name: &name}, admin: true, wrongUID: true},
		{label: "empty patch", path: "/7", body: empty, code: "007", status: 200, patch: &store.ConnectionPatch{}},
		{label: "255 code points", path: "/7", body: `{"data":{"connection":{"name":"` + boundary + `"}}}`, code: "002", status: 200, patch: &store.ConnectionPatch{Name: &boundary}},
		{label: "invited guest", path: "/7", body: good, code: "189", status: 403, patch: &store.ConnectionPatch{Name: &name}, repoErr: store.ErrConnectionNotManageable},
		{label: "missing or invisible", path: "/7", body: good, code: "215", status: 404, patch: &store.ConnectionPatch{Name: &name}, repoErr: store.ErrConnectionNotFound},
		{label: "no auth", path: "/7", body: good, code: "177", status: 401, noAuth: true},
		{label: "invalid id", path: "/no", body: good, code: "269", status: 422},
		{label: "wrong envelope", path: "/7", body: `{"data":{"connections":[]}}`, code: "269", status: 422, fields: []string{"connection"}},
		{label: "null property", path: "/7", body: `{"data":{"connection":{"name":null}}}`, code: "269", status: 422, fields: []string{"name"}},
		{label: "non-string name", path: "/7", body: `{"data":{"connection":{"name":33}}}`, code: "269", status: 422, fields: []string{"name"}},
		{label: "short name", path: "/7", body: `{"data":{"connection":{"name":""}}}`, code: "269", status: 422, fields: []string{"name"}},
		{label: "long name", path: "/7", body: `{"data":{"connection":{"name":"` + boundary + `a"}}}`, code: "269", status: 422, fields: []string{"name"}},
		{label: "unsafe fields reject valid name atomically", path: "/7", body: `{"data":{"connection":{"name":"safe","enabled":0,"provider":"never-return-me","meta":{"access_secret":"never-return-me"},"credentials":null,"uid":8}}}`, code: "269", status: 422, fields: []string{"enabled", "provider", "meta", "credentials", "uid"}},
		{label: "bulk requires plural", path: "/bulk/7,8", body: good, code: "269", status: 422, fields: []string{"connections"}},
		{label: "sync not dispatched", path: "/7/sync", body: good, code: "217", status: 404},
		{label: "database errors redacted", path: "/7", body: good, code: "332", status: 500, patch: &store.ConnectionPatch{Name: &name}, repoErr: errors.New("never-return-me")},
		{label: "foreign owner projection withheld", path: "/7", body: good, code: "332", status: 500, patch: &store.ConnectionPatch{Name: &name}, wrongUID: true},
	} {
		t.Run(tc.label, func(t *testing.T) {
			p := store.Principal{UserID: 7, Role: "user"}
			if tc.admin {
				p.Role = "admin"
			}
			row := store.ConnectionMetadata{ID: 7, UID: 7, Name: name, Provider: "ufanet-smart-home", Meta: map[string]json.RawMessage{
				"contract": json.RawMessage(`"1234"`), "password": json.RawMessage(`"never-return-me"`),
			}}
			if tc.wrongUID {
				row.UID++
			}
			if tc.patch != nil && tc.patch.Name != nil {
				row.Name = *tc.patch.Name
			}
			repo := &stubConnectionPatch{stubSessions: stubSessions{p: p}, row: row, changed: tc.code == "002", err: tc.repoErr}
			s, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			bearer := auth
			if tc.noAuth {
				bearer = ""
			}
			w := connectionPatchRequest(s, tc.path, tc.body, bearer)
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			if tc.patch == nil {
				if repo.calls != 0 {
					t.Fatal("rejected request reached the store")
				}
			} else if repo.calls != 1 || repo.principal != p || repo.id != 7 || !reflect.DeepEqual(repo.patch, *tc.patch) || repo.gotToken != "view" {
				t.Fatalf("unexpected patch call: id=%d calls=%d principal=%+v patch=%+v", repo.id, repo.calls, repo.principal, repo.patch)
			}
			if strings.Contains(w.Body.String(), "never-return-me") {
				t.Fatal("response leaked credential or database error")
			}
			if tc.status == 200 {
				data := env["data"].(map[string]any)["connection"].(map[string]any)
				if data["name"] != row.Name || w.Header().Get("Cache-Control") != "private, no-store" {
					t.Fatalf("unexpected success view")
				}
				assertSessionItemJSON(t, data["meta"], `{"contract":"1234"}`)
			}
			if len(tc.fields) > 0 {
				fields := env["error"].(map[string]any)["fields"].(map[string]any)
				for _, field := range tc.fields {
					if fields[field] == nil {
						t.Errorf("missing validation error for %s", field)
					}
				}
			}
		})
	}
}

func TestConnectionCredentialPatchWire(t *testing.T) {
	const meta = `"meta":{"contract":"1234","password":"never-return-me"}`
	for _, tc := range []struct {
		label, fields string
		status        int
		code          string
	}{
		{"replace and rename", meta + `,"name":"Door"`, 200, "002"},
		{"foreign admin projection", meta, 500, "332"},
		{"provider reassignment", meta + `,"provider":"tuya_cloud"`, 422, "269"},
		{"activation", meta + `,"enabled":1`, 422, "269"},
		{"partial", `"meta":{"password":"never-return-me"}`, 422, "269"},
		{"unknown key", `"meta":{"contract":"1234","password":"test","never-return-me":true}`, 422, "269"},
		{"blank secret", `"meta":{"access_id":"id","access_secret":" ","endpoint":"eu"}`, 422, "269"},
		{"nested secret", `"meta":{"access_id":"id","access_secret":"test","endpoint":"eu","tuya_uid":{"secret":"never-return-me"}}`, 422, "269"},
		{"null", `"meta":null`, 422, "269"},
	} {
		t.Run(tc.label, func(t *testing.T) {
			p := store.Principal{UserID: 7, Role: "admin"}
			row := store.ConnectionMetadata{ID: 7, UID: 7, Name: "Door", Provider: "ufanet-smart-home", Status: "unknown", Meta: map[string]json.RawMessage{"contract": json.RawMessage(`"1234"`), "password": json.RawMessage(`"never-return-me"`)}}
			if tc.status == 500 {
				row.UID++
			}
			repo := &stubConnectionPatch{stubSessions: stubSessions{p: p}, row: row, changed: true}
			s, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			w := connectionPatchRequest(s, "/7", `{"data":{"connection":{`+tc.fields+`}}}`, "Bearer view")
			if strings.Contains(w.Body.String(), "never-return-me") {
				t.Fatal("credential leaked")
			}
			checkSessionItemEnvelope(t, w, tc.status, tc.code)
			if tc.status == 422 && repo.calls != 0 {
				t.Fatal("invalid patch reached store")
			}
			if tc.status == 200 {
				var want store.ConnectionPatch
				want.Name = &row.Name
				if want.ReplaceCredentials(object{"contract": "1234", "password": "never-return-me"}) != nil || !reflect.DeepEqual(repo.patch, want) {
					t.Fatal("replacement not forwarded")
				}
			}
		})
	}
}

func TestConnectionPatchWriteLimit(t *testing.T) {
	const auth = "Bearer view"
	const body = `{"data":{"connection":{}}}`
	now := time.Unix(1_700_000_000, 0)
	repo := &stubConnectionPatch{stubSessions: stubSessions{p: store.Principal{UserID: 7, Role: "user"}}, row: store.ConnectionMetadata{ID: 7, UID: 7}}
	s, err := newServer("", func() time.Time { return now }, repo)
	if err != nil {
		t.Fatal(err)
	}
	w := connectionPatchRequest(s, "/7/?partial_allowed=false", body, auth)
	if w.Code != 307 || !strings.HasSuffix(w.Header().Get("Location"), "/v1/connections/7?partial_allowed=false") || w.Header().Get("Cursed-Code") != "055" {
		t.Fatalf("unexpected trailing slash redirect: %d %v", w.Code, w.Header())
	}
	for range 10 {
		checkSessionItemEnvelope(t, connectionPatchRequest(s, "/7", body, auth), 200, "007")
	}
	w = connectionPatchRequest(s, "/bulk/7", `{"data":{"connections":[{}]}}`, auth)
	checkSessionItemEnvelope(t, w, 429, "321")
	if w.Header().Get("Retry-After") == "" || w.Header().Get("Cursed-Rate-Limit-Limit") != "10" || repo.calls != 10 {
		t.Fatalf("unexpected write limit: %d %v", repo.calls, w.Header())
	}
	now = now.Add(6 * time.Second)
	checkSessionItemEnvelope(t, connectionPatchRequest(s, "/7", body, auth), 200, "007")
}

func TestConnectionPatchBulkValidation(t *testing.T) {
	for _, tc := range []struct {
		ids, items, code string
		status           int
	}{
		{"1", "", "073", 400},
		{"1", strings.Repeat("{},", 50) + "{}", "132", 400},
		{"1,x", "{},{}", "269", 422},
		{"1,01", "{},{}", "269", 422},
		{"1,2", `{},{"name":""}`, "269", 422},
		{"1,2", `{},null`, "269", 422},
		{"1,2", `{},{"name":"also rejected","provider":"never-return-me","enabled":1,"meta":{"token":"never-return-me"},"credentials":{}}`, "269", 422},
	} {
		repo := &stubConnectionPatch{stubSessions: stubSessions{p: store.Principal{UserID: 7, Role: "user"}}}
		s, err := newServer("", time.Now, repo)
		if err != nil {
			t.Fatal(err)
		}
		w := connectionPatchRequest(s, "/bulk/"+tc.ids, `{"data":{"connections":[`+tc.items+`]}}`, "Bearer view")
		env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
		if repo.calls != 0 || strings.Contains(w.Body.String(), "never-return-me") {
			t.Fatal("invalid request dispatched or reflected")
		}
		if tc.ids == "1,01" {
			assertSessionItemJSON(t, env["error"], `{"error":"Some fields are invalid","fields":{"connections":{"error":"length must match the number of ids in the path","type":"array","actual_length":2,"value":1}}}`)
		}
	}
}

func TestConnectionPatchBulkWire(t *testing.T) {
	name := "A"
	edit := store.ConnectionEdit{ID: 7, Patch: store.ConnectionPatch{Name: &name}}
	ok := store.ConnectionPatchResult{Connection: store.ConnectionMetadata{ID: 7, UID: 7, Name: name, Provider: "tuya_cloud", Meta: map[string]json.RawMessage{"access_secret": json.RawMessage(`"never-return-me"`)}}}
	missing := store.ConnectionPatchResult{Err: store.ErrConnectionNotFound}
	guest := store.ConnectionPatchResult{Err: store.ErrConnectionNotManageable}
	const single = `{"data":{"connections":[{"name":"A"}]}}`
	for _, tc := range []struct {
		label, path, body, code string
		status                  int
		noAuth, partial         bool
		edits                   []store.ConnectionEdit
		rows                    []store.ConnectionPatchResult
		err                     error
		failed                  string
	}{
		{label: "no auth", path: "7",
			body: single, noAuth: true,
			code: "177", status: 401},
		{label: "full including no-op", path: "7,07,2",
			body: `{"data":{"connections":[{"name":"A"},{}]}}`,
			code: "002", status: 200, edits: []store.ConnectionEdit{edit, {ID: 2}},
			rows: []store.ConnectionPatchResult{ok, {Connection: store.ConnectionMetadata{ID: 2, UID: 7}}}},
		{label: "atomic missing", path: "7,2",
			body: `{"data":{"connections":[{"name":"A"},{}]}}`,
			code: "215", status: 404, edits: []store.ConnectionEdit{edit, {ID: 2}}, err: store.ErrConnectionNotFound},
		{label: "mixed in path order", path: "4,3,7,2?partial_allowed=true",
			body: `{"data":{"connections":[{},{"name":"drop","meta":{"secret":"never-return-me"}},{"name":"A"},{}]}}`,
			code: "004", status: 200, partial: true, edits: []store.ConnectionEdit{{ID: 4}, edit, {ID: 2}},
			rows:   []store.ConnectionPatchResult{missing, ok, guest},
			failed: `[{"id":4,"error":{"error":"Соединение не найдено"}},{"id":3,"error":{"error":"Validation error","fields":{"meta":{"error":"not supported by metadata-only connection PATCH"}}}},{"id":2,"error":{"error":"Изменение соединения доступно только владельцу или admin"}}]`},
		{label: "all missing", path: "7?partial_allowed=false",
			body: `{"data":{"connections":[{"name":"A"}]},"options":{"partial_allowed":true}}`,
			code: "215", status: 404, partial: true, edits: []store.ConnectionEdit{edit},
			rows:   []store.ConnectionPatchResult{missing},
			failed: `[{"id":7,"error":{"error":"Соединение не найдено"}}]`},
		{label: "mixed failures", path: "7,2?partial_allowed=true",
			body: `{"data":{"connections":[{"name":"A"},{"name":""}]}}`,
			code: "269", status: 422, partial: true, edits: []store.ConnectionEdit{edit},
			rows:   []store.ConnectionPatchResult{guest},
			failed: `[{"id":7,"error":{"error":"Изменение соединения доступно только владельцу или admin"}},{"id":2,"error":{"error":"Validation error","fields":{"name":{"error":"too short","type":"string","min_length":1,"actual_length":0}}}}]`},
		{label: "all invalid", path: "7?partial_allowed=true",
			body: `{"data":{"connections":[{"enabled":0}]}}`,
			code: "269", status: 422,
			failed: `[{"id":7,"error":{"error":"Validation error","fields":{"enabled":{"error":"not supported by metadata-only connection PATCH"}}}}]`},
		{label: "foreign projection", path: "7",
			body: single,
			code: "332", status: 500, edits: []store.ConnectionEdit{edit},
			rows: []store.ConnectionPatchResult{{Connection: store.ConnectionMetadata{ID: 7, UID: 1}}}},
		{label: "database failure", path: "7?partial_allowed=true",
			body: single,
			code: "332", status: 500, partial: true, edits: []store.ConnectionEdit{edit}, err: errors.New("never-return-me")},
	} {
		t.Run(tc.label, func(t *testing.T) {
			p := store.Principal{UserID: 7, Role: "user"}
			repo := &stubConnectionPatch{stubSessions: stubSessions{p: p}, results: tc.rows, err: tc.err}
			s, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			auth := "Bearer view"
			if tc.noAuth {
				auth = ""
			}
			w := connectionPatchRequest(s, "/bulk/"+tc.path, tc.body, auth)
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			if !reflect.DeepEqual(repo.edits, tc.edits) || repo.partial != tc.partial || tc.edits != nil && (repo.calls != 1 || repo.principal != p) || tc.edits == nil && repo.calls != 0 {
				t.Fatalf("unexpected calls=%d edits=%v", repo.calls, repo.edits)
			}
			if strings.Contains(w.Body.String(), "never-return-me") {
				t.Fatal("leaked secrets")
			}
			data := env["data"].(map[string]any)
			if tc.failed != "" {
				bulk := data["connections"].(map[string]any)
				assertSessionItemJSON(t, bulk["failed"], tc.failed)
				if tc.code == "004" {
					want, _ := json.Marshal([]store.ConnectionMetadata{ok.Connection.ForPrincipal(p)})
					assertSessionItemJSON(t, bulk["succeeded"], string(want))
				} else {
					assertSessionItemJSON(t, bulk["succeeded"], `[]`)
				}
			} else if tc.code == "002" {
				want, _ := json.Marshal(restrictConnections([]store.ConnectionMetadata{ok.Connection, tc.rows[1].Connection}, p))
				assertSessionItemJSON(t, data["connections"], string(want))
			} else {
				assertSessionItemJSON(t, data, `{}`)
			}
		})
	}
}
