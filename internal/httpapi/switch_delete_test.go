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
	repo := &stubSwitchBulkDelete{}
	repo.p = store.Principal{UserID: 8, Role: "user"}
	zero := int64(0)
	repo.row = store.SwitchMetadata{ID: 12, Owner: 8, Notify: &zero}
	s, err := newServer("", func() time.Time { return time.Unix(1_700_000_000, 0) }, repo)
	if err != nil {
		t.Fatal(err)
	}
	checkSessionItemEnvelope(t, runSwitchWrite(s, http.MethodDelete, path, "", token), 404, "217")
	const bulkPath = "/v1/switches/bulk/12"
	checkSessionItemEnvelope(t, runSwitchWrite(s, http.MethodDelete, bulkPath, "", token), 404, "217")
	s.allowQuiescentSwitchDelete = true
	for _, p := range []string{"/v1/switches", "/v1/switches/", "/v1/switches/bulk", bulkPath + "/other", path + "/state", path + "/open"} {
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
	for i := 0; i < 19; i++ {
		checkSessionItemEnvelope(t, runSwitchWrite(s, http.MethodPatch, path, `{"data":{"switch":{}}}`, token), 200, "007")
	}
	checkSessionItemEnvelope(t, runSwitchWrite(s, http.MethodDelete, path, "", token), 200, "009")
	checkSessionItemEnvelope(t, runSwitchWrite(s, http.MethodDelete, path, "", token), 429, "321")
	checkSessionItemEnvelope(t, runSwitchWrite(s, http.MethodDelete, bulkPath, "{", token), 429, "321")
	if repo.deletes != 1 {
		t.Fatalf("delete was called %d times", repo.deletes)
	}
}

var _ switchBulkDeleteRepository = store.Store{}

type stubSwitchBulkDelete struct {
	stubSwitchDelete
	ids      []int64
	partial  bool
	outcomes []error
}

func (s *stubSwitchBulkDelete) DeleteSwitches(_ context.Context, p store.Principal, ids []int64, partial bool) ([]error, error) {
	s.actor, s.ids, s.partial = p, ids, partial
	s.deletes++
	return s.outcomes, s.deleteErr
}

func TestSwitchBulkDelete(t *testing.T) {
	const path, token = "/v1/switches/bulk/", "switch-token"
	const missing = `{"id":9,"error":{"error":"Устройство не найдено"}}`
	const locked = `{"id":4,"error":{"error":"Switch is outside the quiescent local deletion scope"}}`
	large := make([]string, store.MaxSwitchBulk+1)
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
		{name: "ordered distinct", suffix: "12,%2009,012", ids: []int64{12, 9}, outcomes: []error{nil, nil}, status: 200, code: "009", data: `{"switches":[{"id":12},{"id":9}]}`},
		{name: "atomic default", suffix: "12,9", ids: []int64{12, 9}, err: store.ErrSwitchNotFound, status: 404, code: "215"},
		{name: "body overrides query", suffix: "4,12,9?partial_allowed=bad", body: `{"data":{},"options":{"partial_allowed":true}}`, ids: []int64{4, 12, 9}, partial: true, outcomes: []error{store.ErrSwitchDeleteLocked, nil, store.ErrSwitchNotFound}, status: 200, code: "012", data: `{"switches":{"succeeded":[{"id":12}],"failed":[` + locked + `,` + missing + `]}}`},
		{name: "common cause", suffix: "9,09?partial_allowed=true", ids: []int64{9}, partial: true, outcomes: []error{store.ErrSwitchNotFound}, status: 404, code: "215", data: `{"switches":{"succeeded":[],"failed":[` + missing + `]}}`},
		{name: "mixed causes", suffix: "9,4?partial_allowed=yes", ids: []int64{9, 4}, partial: true, outcomes: []error{store.ErrSwitchNotFound, store.ErrSwitchDeleteLocked}, status: 422, code: "269", data: `{"switches":{"succeeded":[],"failed":[` + missing + `,` + locked + `]}}`},
		{name: "overflow remains numeric", suffix: "9,9223372036854775808?partial_allowed=1", ids: []int64{9, -1}, partial: true, outcomes: []error{nil, store.ErrSwitchNotFound}, status: 200, code: "012", data: `{"switches":{"succeeded":[{"id":9}],"failed":[{"id":9223372036854775808,"error":{"error":"Устройство не найдено"}}]}}`},
		{name: "database error", suffix: "9?partial_allowed=true", ids: []int64{9}, partial: true, err: errors.New("SECRET"), status: 500, code: "332"},
		{name: "envelope before auth", suffix: "x", body: `{`, unauth: true, status: 400, code: "063"},
		{name: "options before auth", suffix: "x?partial_allowed=bad", unauth: true, status: 400, code: "066"},
		{name: "auth before ids", suffix: "x", unauth: true, status: 401, code: "177"},
		{name: "bad ids", suffix: "9,,12", status: 422, code: "269"},
		{name: "limit", suffix: strings.Join(large, ","), status: 400, code: "132"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &stubSwitchBulkDelete{outcomes: tc.outcomes}
			repo.p = store.Principal{UserID: 8, Role: "user"}
			repo.deleteErr = tc.err
			s, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			s.allowQuiescentSwitchDelete = true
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
