package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ invitationWriteRepository = store.Store{}

type stubInvitationWrite struct {
	stubSessions
	action   string
	id       int64
	input    store.NewInvitation
	actor    store.Principal
	changed  bool
	writeErr error
}

func (s *stubInvitationWrite) CreateInvitation(_ context.Context, p store.Principal, input store.NewInvitation, now time.Time) (store.InvitationWrite, error) {
	s.action, s.input, s.actor = "create", input, p
	return store.InvitationWrite{ID: 8, DeviceType: input.DeviceType, DeviceID: input.DeviceID, Email: input.Email,
		InvitedBy: p.UserID, Status: "pending", AddedAt: now.Unix()}, s.writeErr
}

func (s *stubInvitationWrite) AcceptInvitation(_ context.Context, p store.Principal, id int64, now time.Time) (store.InvitationWrite, bool, error) {
	s.action, s.id, s.actor = "accept", id, p
	ts := now.Unix()
	return store.InvitationWrite{ID: id, DeviceType: "connections", DeviceID: 72, Email: "guest@example.com",
		InvitedBy: 7, Status: "accepted", AddedAt: 1, UpdatedAt: &ts}, s.changed, s.writeErr
}

func (s *stubInvitationWrite) DeclineInvitation(_ context.Context, p store.Principal, id int64) error {
	s.action, s.id, s.actor = "decline", id, p
	return s.writeErr
}

func (s *stubInvitationWrite) DeleteInvitation(_ context.Context, p store.Principal, id int64) error {
	s.action, s.id, s.actor = "delete", id, p
	return s.writeErr
}

func TestInvitationWriteWire(t *testing.T) {
	const (
		base    = "/v1/invitations"
		body    = `{"data":{"invitation":{"device_type":"connections","device_id":"72","email":"Guest@Example.COM"}}}`
		created = `{"invitation":{"id":8,"device_type":"connections","device_id":72,"email":"guest@example.com","invited_by":7,"status":"pending","added_at":20,"updated_at":null}}`
		edited  = `{"invitation":{"id":8,"device_type":"connections","device_id":72,"email":"guest@example.com","invited_by":7,"status":"accepted","added_at":1,"updated_at":20}}`
		deleted = `{"invitation":{"id":8}}`
	)
	for _, tc := range []struct {
		name, method, path, body, code, action, data string
		status                                       int
		changed, noAuth                              bool
		repoErr                                      error
	}{
		{name: "create", method: "POST", body: body, status: 201, code: "039", action: "create", data: created},
		{name: "accept ignores body", method: "POST", path: "/8/accept", body: "{", status: 200, code: "002", action: "accept", changed: true, data: edited},
		{name: "idempotent accept", method: "POST", path: "/8/accept", status: 200, code: "007", action: "accept", data: edited},
		{name: "decline", method: "POST", path: "/8/decline", status: 200, code: "009", action: "decline", data: deleted},
		{name: "delete optional body", method: "DELETE", path: "/8", body: " \r\n", status: 200, code: "009", action: "delete", data: deleted},
		{name: "delete envelope", method: "DELETE", path: "/8", body: `{"data":{},"options":{"partial_allowed":true}}`, status: 200, code: "009", action: "delete", data: deleted},
		{name: "delete malformed", method: "DELETE", path: "/8", body: "{", status: 400, code: "063"},
		{name: "delete validates options", method: "DELETE", path: "/8?partial_allowed=x", status: 400, code: "066"},
		{name: "create auth", method: "POST", body: body, status: 401, code: "177", noAuth: true},
		{name: "create malformed", method: "POST", body: `{"data":{"invitation":{"device_type":"x","device_id":{},"email":"bad","recipient_id":2}}}`, status: 422, code: "269"},
		{name: "bad path", method: "POST", path: "/bad/accept", status: 422, code: "269"},
		{name: "covered", method: "POST", body: body, status: 400, code: "396", action: "create", repoErr: store.ErrInvitationWriteCovered},
		{name: "duplicate", method: "POST", body: body, status: 400, code: "396", action: "create", repoErr: store.ErrInvitationWriteDuplicate},
		{name: "owner", method: "POST", body: body, status: 400, code: "397", action: "create", repoErr: store.ErrInvitationWriteOwner},
		{name: "invalid", method: "POST", body: body, status: 400, code: "390", action: "create", repoErr: store.ErrInvitationWriteInvalid},
		{name: "not visible", method: "DELETE", path: "/8", status: 404, code: "215", action: "delete", repoErr: store.ErrInvitationWriteNotFound},
		{name: "visible but cannot decline", method: "POST", path: "/8/decline", status: 403, code: "189", action: "decline", repoErr: store.ErrInvitationWriteForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := store.Principal{UserID: 7, Role: "user"}
			repo := &stubInvitationWrite{stubSessions: stubSessions{p: p}, changed: tc.changed, writeErr: tc.repoErr}
			s, err := newServer("", func() time.Time { return time.Unix(20, 0) }, repo)
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest(tc.method, base+tc.path, strings.NewReader(tc.body))
			r.Header.Set("Content-Type", "application/json")
			if !tc.noAuth {
				r.Header.Set("Authorization", "Bearer example")
			}
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			assertSessionItemJSON(t, env["data"], tc.data)
			if repo.action != tc.action || (tc.action != "" && repo.actor != p) {
				t.Fatalf("unexpected repository call: %s, %+v", repo.action, repo.actor)
			}
			if tc.action == "create" && repo.input != (store.NewInvitation{DeviceType: "connections", DeviceID: 72, Email: "guest@example.com"}) {
				t.Fatalf("unexpected validated input: %+v", repo.input)
			}
			if tc.action != "" && tc.action != "create" && repo.id != 8 {
				t.Fatalf("unexpected invitation id: %d", repo.id)
			}
		})
	}
}

func TestInvitationWriteSharedRateLimit(t *testing.T) {
	s, err := newServer("", func() time.Time { return time.Unix(20, 0) }, &stubInvitationWrite{})
	if err != nil {
		t.Fatal(err)
	}
	request := func(method, path, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		return w
	}
	w := request("POST", "/v1/invitations/2/accept/?x=y", "")
	if w.Code != http.StatusTemporaryRedirect || w.Header().Get("Location") != "http://example.com/v1/invitations/2/accept?x=y" || w.Body.Len() != 0 {
		t.Fatalf("unexpected redirect: %d %v %s", w.Code, w.Header(), w.Body)
	}
	for range 5 {
		checkSessionItemEnvelope(t, request("POST", "/v1/invitations", `{"data":{"invitation":{"device_type":"cams","device_id":1,"email":"g@example.com"}}}`), 401, "177")
		checkSessionItemEnvelope(t, request("POST", "/v1/invitations/2/accept", ""), 401, "177")
		checkSessionItemEnvelope(t, request("POST", "/v1/invitations/2/decline", ""), 401, "177")
		checkSessionItemEnvelope(t, request("DELETE", "/v1/invitations/2", ""), 401, "177")
	}
	w = request("DELETE", "/v1/invitations/2", "")
	checkSessionItemEnvelope(t, w, 429, "321")
	if w.Header().Get("Cursed-Rate-Limit-Limit") != "20" || w.Header().Get("Retry-After") == "" {
		t.Fatalf("unexpected limit headers: %v", w.Header())
	}
}

func TestInvitationWriteRouteScope(t *testing.T) {
	for _, tc := range []struct{ method, path string }{
		{"GET", "/v1/invitations/7"}, {"OPTIONS", "/v1/invitations"},
		{"POST", "/v1/invitations/bulk"}, {"DELETE", "/v1/invitations/bulk/7"},
		{"POST", "/v1/users/me/invitations"}, {"POST", "/v1/invitations//accept"},
	} {
		if action, _ := invitationWriteRoute(tc.method, tc.path); action != "" {
			t.Errorf("unexpectedly routed %s %s to %s", tc.method, tc.path, action)
		}
	}
}
