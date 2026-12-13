package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ switchDeleteRepository = store.Store{}

type stubSwitchDelete struct {
	stubSwitchWrite
	deletedID int64
	actor     store.Principal
	deletes   int
	deleteErr error
}

func (s *stubSwitchDelete) DeleteSwitch(_ context.Context, p store.Principal, id int64) error {
	s.deletedID, s.actor = id, p
	s.deletes++
	return s.deleteErr
}

func TestSwitchDeleteWire(t *testing.T) {
	for _, tc := range []struct {
		name, path, role, token, code string
		status, calls                 int
		err                           error
	}{
		{"owner", "12?partial_allowed=bad", "user", "switch-token", "009", 200, 1, nil},
		{"admin", "12", "admin", "switch-token", "009", 200, 1, nil},
		{"accepted direct guest", "12", "user", "switch-token", "189", 403, 1, store.ErrSwitchNotManageable},
		{"missing or invisible", "12", "user", "switch-token", "215", 404, 1, store.ErrSwitchNotFound},
		{"synced", "12", "admin", "switch-token", "189", 403, 1, store.ErrSwitchSynced},
		{"not quiescent or local", "12", "user", "switch-token", "307", 423, 1, store.ErrSwitchDeleteLocked},
		{"invalid principal", "12", "guest", "switch-token", "167", 401, 0, nil},
		{"query token cannot delete", "12?token=other", "user", "", "177", 401, 0, nil},
		{"invalid path", "11,12", "user", "switch-token", "269", 422, 0, nil},
		{"database error redacted", "12", "admin", "switch-token", "332", 500, 1, errors.New("SECRET")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := store.Principal{UserID: 8, Role: tc.role}
			repo := &stubSwitchDelete{deleteErr: tc.err}
			repo.p = p
			s, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			s.allowQuiescentSwitchDelete = true
			w := runSwitchWrite(s, http.MethodDelete, "/v1/switches/"+tc.path, `not a JSON envelope: SECRET`, tc.token)
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			if tc.status == 200 {
				assertSessionItemJSON(t, env["data"], `{"switch":{"id":12}}`)
			} else {
				assertSessionItemJSON(t, env["data"], `{}`)
			}
			if tc.code == "269" {
				path := env["error"].(map[string]any)["path"].(map[string]any)
				if path["switch_id"] == nil {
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

func TestSwitchDeleteDispatchAndSharedLimit(t *testing.T) {
	const path, token = "/v1/switches/12", "switch-token"
	repo := &stubSwitchDelete{}
	repo.p = store.Principal{UserID: 8, Role: "user"}
	zero := int64(0)
	repo.row = store.SwitchMetadata{ID: 12, Owner: 8, Notify: &zero}
	s, err := newServer("", func() time.Time { return time.Unix(1_700_000_000, 0) }, repo)
	if err != nil {
		t.Fatal(err)
	}
	checkSessionItemEnvelope(t, runSwitchWrite(s, http.MethodDelete, path, "", token), 404, "217")
	s.allowQuiescentSwitchDelete = true
	for _, p := range []string{"/v1/switches", "/v1/switches/", "/v1/switches/bulk", "/v1/switches/bulk/12", path + "/state", path + "/open"} {
		checkSessionItemEnvelope(t, runSwitchWrite(s, http.MethodDelete, p, "", token), 404, "217")
	}
	w := runSwitchWrite(s, http.MethodDelete, "https://example.test"+path+"/?partial_allowed=false", "", token)
	if w.Code != http.StatusTemporaryRedirect || w.Header().Get("Location") != "https://example.test"+path+"?partial_allowed=false" || repo.deletes != 0 {
		t.Fatalf("unexpected redirect or repository call: %d %v calls=%d", w.Code, w.Header(), repo.deletes)
	}
	for i := 0; i < 19; i++ {
		checkSessionItemEnvelope(t, runSwitchWrite(s, http.MethodPatch, path, `{"data":{"switch":{}}}`, token), 200, "007")
	}
	checkSessionItemEnvelope(t, runSwitchWrite(s, http.MethodDelete, path, "", token), 200, "009")
	checkSessionItemEnvelope(t, runSwitchWrite(s, http.MethodDelete, path, "", token), 429, "321")
	if repo.deletes != 1 {
		t.Fatalf("delete was called %d times", repo.deletes)
	}
}
