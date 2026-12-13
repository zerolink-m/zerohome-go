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

var _ userCreateRepository = store.Store{}

type stubUserCreate struct {
	stubSessions
	inputs  []store.NewUser
	partial bool
	rows    []store.UserCreateResult
	err     error
}

func (s *stubUserCreate) CreateUsers(_ context.Context, _ store.Principal, inputs []store.NewUser, partial bool, _ time.Time) ([]store.UserCreateResult, error) {
	s.inputs, s.partial = inputs, partial
	return s.rows, s.err
}

func TestUserCreateWire(t *testing.T) {
	const (
		good       = `{"name":"Test","surname":"User","email":"TEST@Example.com","password":" secret пароль ","role":null}`
		bad        = `{"name":"Test","surname":"User","email":"not-an-email","password":{"never echo":"secret"},"role":"root","local_connections_allowed":0,"allow_record":1}`
		other      = `{"name":"Next","surname":"User","email":"NEXT@Example.com","password":"x","role":"admin","local_connections_allowed":true}`
		profile    = `{"id":11,"name":"Test","surname":"User","email":"test@example.com","role":"user","allow_record":0,"allow_tuya_local":0,"local_connections_allowed":false,"motion_detection_allowed":0,"push":null,"push_metadata":null,"added_at":10,"updated_at":10}`
		validation = `{"email":{"error":"invalid format","type":"string","format":"email","value":"not-an-email"},"password":{"error":"type mismatch","type":"string","actual_type":"object"},"role":{"error":"invalid enum value","enum":["admin' or 'user"],"value":"root"},"local_connections_allowed":{"error":"type mismatch","type":"bool","actual_type":"int","value":0},"allow_record":{"error":"unknown field","unknown":true}}`
		emailError = `{"error":"Email уже занят","fields":{"email":{"error":"already taken","type":"string","value":"test@example.com"}}}`
	)
	row := store.UserCreateResult{User: store.UserProfile{ID: 11, Name: "Test", Surname: "User", Email: "test@example.com", Role: "user", AddedAt: 10, UpdatedAt: 10}}
	conflict := &store.UserEmailConflict{Email: "test@example.com"}
	base := `{"data":{"user":` + good + `}}`
	for _, tc := range []struct {
		name, path, body, code, data, failure string
		status, calls                         int
		partial, missingAuth, user            bool
		rows                                  []store.UserCreateResult
		err                                   error
	}{
		{name: "single", body: base, status: 201, code: "039", data: `{"user":` + profile + `}`, calls: 1, rows: []store.UserCreateResult{row}},
		{name: "single duplicate", body: base, status: 400, code: "115", failure: emailError, calls: 1, err: conflict},
		{name: "nonadmin before parsing", path: "/bulk", body: `{`, status: 403, code: "186", user: true},
		{name: "auth required", body: base, status: 401, code: "177", missingAuth: true},
		{name: "single invalid", body: `{"data":{"user":` + bad + `}}`, status: 422, code: "269", failure: `{"error":"Some fields are invalid","fields":` + validation + `}`},
		{name: "single still validates options", path: "?partial_allowed", body: base, status: 400, code: "066"},
		{name: "bulk complete", path: "/bulk?partial_allowed=on", body: `{"data":{"users":[` + good + `]}}`, status: 201, code: "039", data: `{"users":[` + profile + `]}`, partial: true, calls: 1, rows: []store.UserCreateResult{row}},
		{name: "bulk duplicate atomic", path: "/bulk", body: `{"data":{"users":[` + good + `,` + good + `]}}`, status: 400, code: "115", failure: emailError, calls: 2, err: conflict},
		{name: "bulk validation atomic with body precedence", path: "/bulk?partial_allowed=true", body: `{"data":{"users":[` + good + `,` + bad + `]},"options":{"partial_allowed":false}}`, status: 422, code: "269", failure: `{"error":"Some fields are invalid","fields":{"users":{"error":"invalid item at index 1","type":"array","items":{"index":1,"fields":{"error":"nested validation failed","nested":` + validation + `}}}}}`},
		{name: "bulk partial preserves indices and order", path: "/bulk?partial_allowed=false&partial_allowed=on", body: `{"data":{"users":[` + good + `,` + bad + `,` + other + `]}}`, status: 201, code: "041", partial: true, calls: 2,
			rows: []store.UserCreateResult{{Err: conflict}, row}, data: `{"users":{"succeeded":[` + profile + `],"failed":[{"id":0,"error":` + emailError + `},{"id":1,"error":{"error":"Validation error","fields":` + validation + `}}]}}`},
		{name: "bulk all failed duplicate", path: "/bulk", body: `{"data":{"users":[` + good + `]},"options":{"partial_allowed":true}}`, status: 422, code: "269", partial: true, calls: 1,
			rows: []store.UserCreateResult{{Err: conflict}}, data: `{"users":{"succeeded":[],"failed":[{"id":0,"error":` + emailError + `}]}}`, failure: `{"error":"Email уже занят"}`},
		{name: "bulk all failed validation", path: "/bulk?partial_allowed=yes", body: `{"data":{"users":[false]}}`, status: 422, code: "269",
			data: `{"users":{"succeeded":[],"failed":[{"id":0,"error":{"error":"Validation error","fields":{"data":{"error":"type mismatch","type":"object","actual_type":"bool","value":false}}}}]}}`, failure: `{"error":"Validation error"}`},
		{name: "bulk empty", path: "/bulk", body: `{"data":{"users":[]}}`, status: 400, code: "073"},
		{name: "bulk limit", path: "/bulk", body: `{"data":{"users":[` + strings.Repeat(`{},`, 100) + `{}]}}`, status: 400, code: "132"},
		{name: "body empty", body: " \r\n", status: 400, code: "073"},
		{name: "invalid JSON", body: "{} {}", status: 400, code: "063"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := store.Principal{UserID: 7, Role: "admin"}
			if tc.user {
				p.Role = "user"
			}
			repo := &stubUserCreate{stubSessions: stubSessions{p: p}, rows: tc.rows, err: tc.err}
			s, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest(http.MethodPost, "/v1/users"+tc.path, strings.NewReader(tc.body))
			r.Header.Set("Content-Type", "application/json; charset=utf-8")
			if !tc.missingAuth {
				r.Header.Set("Authorization", "Bearer example")
			}
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			assertSessionItemJSON(t, env["data"], tc.data)
			if tc.failure != "" || tc.status < 400 {
				assertSessionItemJSON(t, env["error"], tc.failure)
			}
			if len(repo.inputs) != tc.calls || (tc.calls > 0 && repo.partial != tc.partial) {
				t.Fatal("unexpected repository call")
			}
			if tc.calls != 0 && (repo.inputs[0].Email != "test@example.com" || repo.inputs[0].Password != " secret пароль " || repo.inputs[0].Role != "") {
				t.Fatal("expected normalized email, unchanged password, and optional role")
			}
			if tc.name == "bulk partial preserves indices and order" && (!repo.inputs[1].LocalConnectionsAllowed || repo.inputs[1].Role != "admin") {
				t.Fatal("explicit creation properties were dropped")
			}
			if strings.Contains(w.Body.String(), "secret") {
				t.Fatal("response leaked credential material")
			}
		})
	}
}

func TestUserCreateSharesUsersWriteBudget(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	repo := &struct {
		stubSessionItems
		userCreateRepository
	}{userCreateRepository: &stubUserCreate{}}
	s, err := newServer("", func() time.Time { return now }, repo)
	if err != nil {
		t.Fatal(err)
	}
	paths := []string{"/v1/users", "/v1/users/bulk"}
	request := func(method, path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(method, path, nil)
		r.RemoteAddr = "192.0.2.1:1234"
		s.ServeHTTP(w, r)
		return w
	}
	for _, path := range paths {
		w := request(http.MethodPost, path+"/?partial_allowed=true")
		if w.Code != http.StatusTemporaryRedirect || w.Header().Get("Cursed-Code") != "055" ||
			w.Header().Get("Location") != "http://example.com"+path+"?partial_allowed=true" || w.Body.Len() != 0 {
			t.Fatalf("unexpected redirect for %s: %d %v", path, w.Code, w.Header())
		}
	}
	for i := range 19 {
		checkSessionItemEnvelope(t, request(http.MethodPost, paths[i%2]), 401, "177")
	}
	checkSessionItemEnvelope(t, request(http.MethodDelete, "/v1/users/7/sessions/1"), 401, "177")
	w := request(http.MethodPost, paths[1])
	checkSessionItemEnvelope(t, w, 429, "321")
	if w.Header().Get("Cursed-Rate-Limit-Limit") != "20" || w.Header().Get("Retry-After") == "" {
		t.Fatalf("unexpected rate limit headers: %v", w.Header())
	}
}
