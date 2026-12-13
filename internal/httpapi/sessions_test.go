package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/listquery"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type stubSessions struct {
	p                store.Principal
	authErr, listErr error
	gotToken, gotUA  string
	gotUID           int64
	gotQuery         listquery.Query
	rows             []store.Session
}

func (s *stubSessions) AuthenticateRequest(_ context.Context, token, ua string, _ time.Time) (store.Principal, error) {
	s.gotToken, s.gotUA = token, ua
	return s.p, s.authErr
}

func (s *stubSessions) ListParsedSessions(_ context.Context, _ store.Principal, uid int64, q listquery.Query, _ time.Time) ([]store.Session, int64, error) {
	s.gotUID, s.gotQuery = uid, q
	return s.rows, int64(len(s.rows)), s.listErr
}

func TestSessionDiscoveryScope(t *testing.T) {
	const path = "/v1/users/4/sessions"
	const schema = "/v1/_cursed/schema" + path
	for _, tc := range []struct {
		name, method, path, auth, allow string
		principal                       store.Principal
		status                          int
		authErr                         error
	}{
		{"anonymous options", "OPTIONS", path, "", "OPTIONS", store.Principal{}, 200, nil},
		{"foreign options", "OPTIONS", path, "Bearer example", "OPTIONS", store.Principal{UserID: 8}, 200, nil},
		{"owner options", "OPTIONS", path, "Bearer example", "GET, OPTIONS", store.Principal{UserID: 4}, 200, nil},
		{"invalid token", "OPTIONS", path, "Bearer example", "", store.Principal{}, 401, store.ErrTokenInvalid},
		{"anonymous schema", "GET", schema, "", "", store.Principal{}, 401, nil},
		{"foreign schema", "GET", schema, "Bearer example", "", store.Principal{UserID: 8}, 404, nil},
		{"owner schema", "GET", schema, "Bearer example", "", store.Principal{UserID: 4}, 200, nil},
		{"admin schema", "GET", schema, "Bearer example", "", store.Principal{UserID: 8, Role: "admin"}, 200, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &stubSessions{p: tc.principal, authErr: tc.authErr}
			handler, err := NewWithSessions("", repo)
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest(tc.method, tc.path, nil)
			if tc.auth != "" {
				r.Header.Set("Authorization", tc.auth)
			}
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			if w.Code != tc.status || w.Header().Get("Allow") != tc.allow || repo.gotUID != 0 {
				t.Fatalf("unexpected discovery response: %d %v %s", w.Code, w.Header(), w.Body)
			}
			wantURL := ""
			if tc.allow == "GET, OPTIONS" {
				wantURL = "http://example.com" + schema
			}
			if w.Header().Get("Cursed-Schema-Url") != wantURL {
				t.Fatalf("unexpected schema URL: %v", w.Header())
			}
			if tc.method == "GET" && tc.status == 200 {
				var envelope struct {
					Data struct {
						Schema struct {
							Path string `json:"path_template"`
						} `json:"schema"`
					} `json:"data"`
				}
				if err := json.Unmarshal(w.Body.Bytes(), &envelope); err != nil || envelope.Data.Schema.Path != sessionListPath {
					t.Fatalf("invalid schema JSON: %v", err)
				}
			}
		})
	}
}

func TestSessionReadBudgetOverridesGlobalHeaders(t *testing.T) {
	repo := &stubSessions{p: store.Principal{UserID: 4}}
	handler, err := newServer("", func() time.Time { return time.Unix(1_700_000_000, 0) }, repo)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i <= 60; i++ {
		r := httptest.NewRequest(http.MethodGet, "/v1/users/4/sessions", nil)
		r.Header.Set("Authorization", "Bearer example")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if i < 60 && (w.Code != 200 || w.Header().Get("Cursed-Rate-Limit-Limit") != "300") {
			t.Fatalf("expected successful request with global budget headers: %d %v", w.Code, w.Header())
		}
		if i == 60 && (w.Code != 429 || w.Header().Get("Cursed-Rate-Limit-Policy") != "60;w=60" || w.Header().Get("Retry-After") != "2") {
			t.Fatalf("expected session budget denial: %d %v", w.Code, w.Header())
		}
	}
}

func TestSessionListWire(t *testing.T) {
	for _, tc := range []struct {
		name, auth, path, code string
		status                 int
		authErr, listErr       error
		rows                   []store.Session
	}{
		{name: "anonymous", path: "/v1/users/4/sessions", code: "177", status: 401},
		{name: "wrong scheme", auth: "Basic x", path: "/v1/users/4/sessions", code: "167", status: 401},
		{name: "invalid", auth: "Bearer example", path: "/v1/users/4/sessions", code: "167", status: 401, authErr: store.ErrTokenInvalid},
		{name: "expired", auth: "Bearer example", path: "/v1/users/4/sessions", code: "170", status: 401, authErr: store.ErrTokenExpired},
		{name: "wrong UA", auth: "Bearer example", path: "/v1/users/4/sessions", code: "167", status: 401, authErr: store.ErrUserAgentMismatch},
		{name: "foreign", auth: "Bearer example", path: "/v1/users/4/sessions", code: "189", status: 403, listErr: store.ErrForbidden},
		{name: "missing user", auth: "Bearer example", path: "/v1/users/4/sessions", code: "215", status: 404, listErr: store.ErrUserNotFound},
		{name: "invalid user", auth: "Bearer example", path: "/v1/users/bad/sessions", code: "269", status: 422},
		{name: "empty", auth: "Bearer example", path: "/v1/users/4/sessions", code: "019", status: 200},
		{name: "rows", auth: "Bearer example", path: "/v1/users/4/sessions?limit=2&offset=1", code: "000", status: 200, rows: []store.Session{{ID: 8, UID: 4}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &stubSessions{p: store.Principal{UserID: 4}, authErr: tc.authErr, listErr: tc.listErr, rows: tc.rows}
			handler, err := NewWithSessions("", repo)
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest(http.MethodGet, tc.path, nil)
			r.Header.Set("Authorization", tc.auth)
			r.Header.Set("User-Agent", "Browser/123")
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			var envelope struct {
				Code string `json:"code"`
				Data struct {
					Sessions []store.Session `json:"sessions"`
				} `json:"data"`
				Error map[string]any `json:"error"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &envelope); err != nil {
				t.Fatal(err)
			}
			if w.Code != tc.status || envelope.Code != tc.code {
				t.Fatalf("got %d %s, want status %d and code %s", w.Code, w.Body, tc.status, tc.code)
			}
			if tc.status == 401 && w.Header().Get("WWW-Authenticate") != "Bearer" {
				t.Fatalf("missing bearer challenge: %v", w.Header())
			}
			if tc.name == "anonymous" && envelope.Error["headers"] == nil {
				t.Fatalf("missing error.headers: %s", w.Body)
			}
			if tc.status == 200 && envelope.Data.Sessions == nil {
				t.Fatalf("sessions must be an array: %s", w.Body)
			}
			if tc.name == "rows" && (repo.gotToken != "example" || repo.gotUA != "Browser/123" || repo.gotUID != 4 || repo.gotQuery.Limit != 2 || repo.gotQuery.Offset != 1) {
				t.Fatal("request was not bound correctly to repository arguments")
			}
		})
	}
}
