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
		{label: "bulk not dispatched", path: "/bulk/7,8", body: good, code: "217", status: 404},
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
	w = connectionPatchRequest(s, "/7", body, auth)
	checkSessionItemEnvelope(t, w, 429, "321")
	if w.Header().Get("Retry-After") == "" || w.Header().Get("Cursed-Rate-Limit-Limit") != "10" || repo.calls != 10 {
		t.Fatalf("unexpected write limit: %d %v", repo.calls, w.Header())
	}
	now = now.Add(6 * time.Second)
	checkSessionItemEnvelope(t, connectionPatchRequest(s, "/7", body, auth), 200, "007")
}
