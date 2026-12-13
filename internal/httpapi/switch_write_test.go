package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ switchWriteRepository = store.Store{}

type stubSwitchWrite struct {
	stubSessions
	patch     store.SwitchPatch
	principal store.Principal
	id        int64
	calls     int
	row       store.SwitchMetadata
	changed   bool
	err       error
}

func (s *stubSwitchWrite) PatchSwitch(_ context.Context, p store.Principal, id int64, patch store.SwitchPatch, _ time.Time) (store.SwitchMetadata, bool, error) {
	s.calls++
	s.patch, s.principal, s.id = patch, p, id
	return s.row, s.changed, s.err
}

func runSwitchWrite(s *server, method, path, body, token string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func TestSwitchWritePatch(t *testing.T) {
	p := store.Principal{UserID: 7, Role: "user"}
	zero := int64(0)
	repo := &stubSwitchWrite{stubSessions: stubSessions{p: p}, changed: true, row: store.SwitchMetadata{
		ID: 12, Owner: p.UserID, Name: "Rename", Notify: &zero, ControlMetadata: []byte(`null`), UpdatedAt: 50,
	}}
	s, err := newServer("", time.Now, repo)
	if err != nil {
		t.Fatal(err)
	}
	w := runSwitchWrite(s, http.MethodPatch, "/v1/switches/12?partial_allowed=true", `{"data":{"switch":{"name":"Rename","enabled":0,"notify":0}}}`, "switch-token")
	env := checkSessionItemEnvelope(t, w, 200, "002")
	assertSessionItemJSON(t, env["data"], `{"switch":{"id":12,"owner":7,"name":"Rename","enabled":0,"notify":0,"control_protocol":null,"control_metadata":null,"state":0,"state_updated_at":0,"last_used":null,"last_used_by":null,"updated_at":50,"added_at":0,"children":null}}`)
	if repo.calls != 1 || repo.principal != p || repo.id != 12 || repo.gotToken != "switch-token" || repo.patch.Name == nil || *repo.patch.Name != "Rename" || !repo.patch.Disable || !repo.patch.DisableNotification {
		t.Fatal("validated patch was not passed to storage")
	}
	if w.Header().Get("Cache-Control") != "private, no-store" {
		t.Fatal("private patch response may be cached")
	}
	repo.changed = false
	w = runSwitchWrite(s, http.MethodPatch, "/v1/switches/12", `{"data":{"switch":{}}}`, "switch-token")
	checkSessionItemEnvelope(t, w, 200, "007")
	if repo.patch != (store.SwitchPatch{}) {
		t.Fatal("omitted fields must not request flag changes")
	}
}

func TestSwitchWritePatchRejectsOperationalFields(t *testing.T) {
	for _, tc := range []struct{ field, raw string }{
		{"enabled", `1`}, {"enabled", `true`}, {"notify", `1`}, {"enabled", `null`}, {"notify", `"0"`},
		{"control_protocol", `"tuya_local"`}, {"control_protocol", `"custom"`}, {"control_protocol", `null`},
		{"control_metadata", `{"url":"http://127.0.0.1/SECRET"}`}, {"control_metadata", `{"ip":"192.168.10.11","local_key":"SECRET"}`},
		{"state", `0`}, {"sync", `true`}, {"owner", `9`}, {"connection_id", `12`}, {"name", `null`},
	} {
		t.Run(tc.field+tc.raw, func(t *testing.T) {
			repo := &stubSwitchWrite{stubSessions: stubSessions{p: store.Principal{UserID: 7, Role: "admin"}}}
			s, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			additional := `"name":"Do not update",`
			if tc.field == "name" {
				additional = ""
			}
			body := `{"options":{"partial_allowed":true},"data":{"switch":{` + additional + `"` + tc.field + `":` + tc.raw + `}}}`
			w := runSwitchWrite(s, http.MethodPatch, "/v1/switches/12", body, "switch-token")
			env := checkSessionItemEnvelope(t, w, 422, "269")
			fields := env["error"].(map[string]any)["fields"].(map[string]any)
			if len(fields) != 1 || fields[tc.field] == nil || strings.Contains(w.Body.String(), "SECRET") || repo.calls != 0 {
				t.Fatal("unsafe field was not atomically rejected without disclosure")
			}
		})
	}
}

func TestSwitchWritePatchPermissions(t *testing.T) {
	for _, tc := range []struct {
		name, role, token, code string
		status, calls           int
		err                     error
	}{
		{"query token is not accepted", "user", "", "177", 401, 0, nil},
		{"unknown role", "viewer", "switch-token", "167", 401, 0, nil},
		{"unseen or missing", "user", "switch-token", "215", 404, 1, store.ErrSwitchNotFound},
		{"visible guest", "user", "switch-token", "189", 403, 1, store.ErrSwitchNotManageable},
		{"synced even for admin", "admin", "switch-token", "189", 403, 1, store.ErrSwitchSynced},
		{"storage failure is opaque", "admin", "switch-token", "332", 500, 1, errors.New("SECRET")},
		{"reject an incorrect owner projection", "user", "switch-token", "332", 500, 1, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			notify := int64(0)
			repo := &stubSwitchWrite{stubSessions: stubSessions{p: store.Principal{UserID: 7, Role: tc.role}},
				row: store.SwitchMetadata{ID: 12, Owner: 22, Notify: &notify, ControlMetadata: []byte(`{"secret":"SECRET"}`)}, err: tc.err}
			s, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			w := runSwitchWrite(s, http.MethodPatch, "/v1/switches/12?token=query", `{"data":{"switch":{"name":"ok"}}}`, tc.token)
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			assertSessionItemJSON(t, env["data"], `{}`)
			if repo.calls != tc.calls || strings.Contains(w.Body.String(), "SECRET") {
				t.Fatalf("unsafe failure: repository calls %d", repo.calls)
			}
		})
	}
}

func TestSwitchWriteDispatchAndRateLimit(t *testing.T) {
	zero := int64(0)
	repo := &stubSwitchWrite{stubSessions: stubSessions{p: store.Principal{UserID: 7, Role: "user"}}, row: store.SwitchMetadata{ID: 12, Owner: 7, Notify: &zero}}
	s, err := newServer("", func() time.Time { return time.Unix(1_700_000_000, 0) }, repo)
	if err != nil {
		t.Fatal(err)
	}
	const body = `{"data":{"switch":{}}}`
	for _, tc := range []struct{ method, path string }{
		{http.MethodPost, "/v1/switches"}, {http.MethodPost, "/v1/switches/bulk"}, {http.MethodPatch, "/v1/switches/bulk/12"},
		{http.MethodPost, "/v1/switches/12/open"}, {http.MethodPatch, "/v1/switches/12/state"},
	} {
		w := runSwitchWrite(s, tc.method, tc.path, body, "switch-token")
		checkSessionItemEnvelope(t, w, 404, "217")
	}
	w := runSwitchWrite(s, http.MethodPatch, "https://example.com/v1/switches/12/?partial_allowed=false", body, "switch-token")
	if w.Code != http.StatusTemporaryRedirect || w.Header().Get("Location") != "https://example.com/v1/switches/12?partial_allowed=false" || repo.calls != 0 {
		t.Fatalf("unexpected redirect: %d %v", w.Code, w.Header())
	}
	for i := 0; i < 20; i++ {
		w := runSwitchWrite(s, http.MethodPatch, "/v1/switches/12", body, "switch-token")
		checkSessionItemEnvelope(t, w, 200, "007")
	}
	w = runSwitchWrite(s, http.MethodPatch, "/v1/switches/12", body, "switch-token")
	checkSessionItemEnvelope(t, w, 429, "321")
	if repo.calls != 20 || w.Header().Get("Retry-After") == "" {
		t.Fatal("missing switch write rate limit")
	}
}
