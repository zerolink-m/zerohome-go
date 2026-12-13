package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ invitationBulkCreateRepository = store.Store{}

type stubInvitationBulkCreate struct {
	stubInvitationWrite
	inputs  []store.NewInvitation
	partial bool
	itemErr []error
	bulkErr error
	calls   int
}

func (s *stubInvitationBulkCreate) CreateInvitations(_ context.Context, p store.Principal, inputs []store.NewInvitation, partial bool, now time.Time) ([]store.InvitationCreateResult, error) {
	s.calls++
	s.inputs, s.partial, s.actor = inputs, partial, p
	if s.bulkErr != nil {
		return nil, s.bulkErr
	}
	out := make([]store.InvitationCreateResult, len(inputs))
	for i, input := range inputs {
		if i < len(s.itemErr) && s.itemErr[i] != nil {
			out[i].Err = s.itemErr[i]
			continue
		}
		out[i].Invitation = store.InvitationWrite{ID: int64(8 + i), DeviceType: input.DeviceType, DeviceID: input.DeviceID,
			Email: input.Email, InvitedBy: p.UserID, Status: "pending", AddedAt: now.Unix()}
	}
	return out, nil
}

func TestInvitationBulkCreateWire(t *testing.T) {
	const (
		item      = `{"device_type":"connections","device_id":"72","email":"Guest@Example.COM"}`
		row       = `{"id":8,"device_type":"connections","device_id":72,"email":"guest@example.com","invited_by":7,"status":"pending","added_at":20,"updated_at":null}`
		malformed = `{"error":"Validation error","fields":{"data":{"error":"type mismatch","type":"object","actual_type":"null","value":null}}}`
		duplicate = `{"error":"Этот email уже приглашён на устройство"}`
		owner     = `{"error":"Нельзя пригласить владельца устройства"}`
		missing   = `{"error":"Устройство не найдено"}`
	)
	batch := func(items string) string { return `{"data":{"invitations":[` + items + `]}}` }
	for _, tc := range []struct {
		name, query, body, code, data, failure string
		status, inputs                         int
		partial, noAuth                        bool
		itemErr                                []error
		bulkErr                                error
	}{
		{name: "full", body: batch(item), code: "039", status: 201, inputs: 1, data: `{"invitations":[` + row + `]}`},
		{name: "empty", body: batch(""), code: "073", status: 400},
		{name: "limit", body: batch(strings.Repeat("null,", 100) + "null"), code: "132", status: 400},
		{name: "query", query: "?partial_allowed=x", body: batch(item), code: "066", status: 400},
		{name: "option overrides query", query: "?partial_allowed=true", body: `{"data":{"invitations":[` + item + `,null]},"options":{"partial_allowed":false}}`, code: "269", status: 422,
			failure: `{"error":"Some fields are invalid","fields":{"invitations":{"error":"invalid item at index 1","type":"array","items":{"index":1,"fields":{"error":"type mismatch","type":"object","actual_type":"null","value":null}}}}}`},
		{name: "atomic invalid fields", body: batch(item + `,{"device_type":"other","device_id":1.2,"email":"bad","recipient_id":2}`), code: "269", status: 422,
			failure: `{"error":"Some fields are invalid","fields":{"invitations":{"error":"invalid item at index 1","type":"array","items":{"index":1,"fields":{"error":"nested validation failed","nested":{"device_type":{"error":"invalid enum value","enum":["cams","switches' or 'connections"],"value":"other"},"device_id":{"error":"Input should be a valid integer, got a number with a fractional part","type":"int","value":1.2},"email":{"error":"invalid format","type":"string","format":"email","value":"bad"},"recipient_id":{"error":"unknown field","unknown":true}}}}}}}`},
		{name: "all invalid", query: "?partial_allowed=yes", body: batch("null"), code: "269", status: 422,
			failure: `{"error":"Validation error"}`, data: `{"invitations":{"succeeded":[],"failed":[{"id":0,"error":` + malformed + `}]}}`},
		{name: "auth", body: batch(item), code: "177", status: 401, noAuth: true},
		{name: "all invalid still requires auth", query: "?partial_allowed=yes", body: batch("null"), code: "177", status: 401, noAuth: true},
		{name: "atomic repeated", body: batch(item + "," + item), code: "390", status: 400, inputs: 2, bulkErr: store.ErrInvitationBulkRepeat,
			failure: `{"error":"Этот email повторяется в запросе для устройства"}`},
		{name: "partial ordered failures", query: "?partial_allowed=on", body: batch(item + "," + item + ",null"), code: "041", status: 201, inputs: 2, partial: true,
			itemErr: []error{nil, store.ErrInvitationBulkPartialRepeat}, data: `{"invitations":{"succeeded":[` + row + `],"failed":[{"id":1,"error":{"error":"Этот email повторяется в запросе для устройства"}},{"id":2,"error":` + malformed + `}]}}`},
		{name: "same cause", query: "?partial_allowed=on", body: batch(item + "," + item), code: "215", status: 404, inputs: 2, partial: true,
			itemErr: []error{store.ErrInvitationWriteDeviceNotFound, store.ErrInvitationWriteDeviceNotFound}, failure: missing,
			data: `{"invitations":{"succeeded":[],"failed":[{"id":0,"error":` + missing + `},{"id":1,"error":` + missing + `}]}}`},
		{name: "mixed invitation causes", query: "?partial_allowed=on", body: batch(item + "," + item), code: "390", status: 400, inputs: 2, partial: true,
			itemErr: []error{store.ErrInvitationWriteOwner, store.ErrInvitationWriteDuplicate}, failure: owner,
			data: `{"invitations":{"succeeded":[],"failed":[{"id":0,"error":` + owner + `},{"id":1,"error":` + duplicate + `}]}}`},
		{name: "mixed validation causes", query: "?partial_allowed=on", body: batch("null," + item), code: "269", status: 422, inputs: 1, partial: true,
			itemErr: []error{store.ErrInvitationWriteDuplicate}, failure: `{"error":"Validation error"}`,
			data: `{"invitations":{"succeeded":[],"failed":[{"id":0,"error":` + malformed + `},{"id":1,"error":` + duplicate + `}]}}`},
		{name: "backend failure", query: "?partial_allowed=on", body: batch(item), code: "332", status: 500, inputs: 1, partial: true, bulkErr: store.ErrNoDB},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := store.Principal{UserID: 7, Role: "user"}
			repo := &stubInvitationBulkCreate{stubInvitationWrite: stubInvitationWrite{stubSessions: stubSessions{p: p}}, itemErr: tc.itemErr, bulkErr: tc.bulkErr}
			s, err := newServer("", func() time.Time { return time.Unix(20, 0) }, repo)
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest(http.MethodPost, "/v1/invitations/bulk"+tc.query, strings.NewReader(tc.body))
			r.Header.Set("Content-Type", "application/json")
			if !tc.noAuth {
				r.Header.Set("Authorization", "Bearer example")
			}
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			assertSessionItemJSON(t, env["data"], tc.data)
			if tc.failure != "" {
				assertSessionItemJSON(t, env["error"], tc.failure)
			}
			wantInputs := make([]store.NewInvitation, tc.inputs)
			for i := range wantInputs {
				wantInputs[i] = store.NewInvitation{DeviceType: "connections", DeviceID: 72, Email: "guest@example.com"}
			}
			if !slices.Equal(repo.inputs, wantInputs) || (tc.inputs == 0 && repo.calls != 0) ||
				(tc.inputs > 0 && (repo.calls != 1 || repo.actor != p || tc.partial != repo.partial)) {
				t.Fatalf("unexpected calls=%d, inputs=%+v, actor=%+v, partial=%t", repo.calls, repo.inputs, repo.actor, repo.partial)
			}
		})
	}
}

func TestInvitationBulkCreateSharedRateLimit(t *testing.T) {
	s, err := newServer("", func() time.Time { return time.Unix(20, 0) }, &stubInvitationBulkCreate{})
	if err != nil {
		t.Fatal(err)
	}
	request := func(path, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		return w
	}
	w := request("https://example.com/v1/invitations/bulk/?partial_allowed=yes", "")
	if w.Code != http.StatusTemporaryRedirect || w.Header().Get("Cursed-Code") != "055" ||
		w.Header().Get("Location") != "https://example.com/v1/invitations/bulk?partial_allowed=yes" || w.Body.Len() != 0 {
		t.Fatalf("unexpected redirect: %d %v %s", w.Code, w.Header(), w.Body)
	}
	for range 10 {
		checkSessionItemEnvelope(t, request("/v1/invitations", `{"data":{"invitation":{"device_type":"cams","device_id":1,"email":"g@example.com"}}}`), 401, "177")
		checkSessionItemEnvelope(t, request("/v1/invitations/bulk", `{"data":{"invitations":[{"device_type":"cams","device_id":1,"email":"g@example.com"}]}}`), 401, "177")
	}
	checkSessionItemEnvelope(t, request("/v1/invitations/bulk", ""), 429, "321")
}
