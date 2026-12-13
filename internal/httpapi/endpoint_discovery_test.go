package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

type discoveryAccounts struct {
	stubAccounts
	lookups int
}

func (s *discoveryAccounts) AuthenticateDiscovery(_ context.Context, token, _ string, _ time.Time) (store.Principal, error) {
	s.lookups++
	switch token {
	case "valid-test-token":
		return store.Principal{SessionID: 9, UserID: 7, Role: "user"}, nil
	case "expired-test-token":
		return store.Principal{}, store.ErrTokenExpired
	default:
		return store.Principal{}, store.ErrTokenInvalid
	}
}

func discoveryRequest(t *testing.T, h http.Handler, method, url, auth string) (*httptest.ResponseRecorder, clientConfigEnvelope) {
	t.Helper()
	r := httptest.NewRequest(method, url, strings.NewReader("not JSON; discovery must not parse this"))
	if auth != "" {
		r.Header.Set("Authorization", auth)
	}
	if method == http.MethodOptions {
		r.Header.Set("Origin", "https://browser.example.test")
		r.Header.Set("Access-Control-Request-Method", "POST")
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	var body clientConfigEnvelope
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("%s %s: %v: %s", method, url, err, w.Body)
	}
	return w, body
}

func TestLegacyExchangeDiscoveryWithoutKey(t *testing.T) {
	h, err := NewWithAccounts("", &discoveryAccounts{}, AuthConfig{})
	if err != nil {
		t.Fatal(err)
	}
	w, body := discoveryRequest(t, h, http.MethodGet, serviceSchemaPrefix+authPrefix+"new-refresh", "Bearer valid-test-token")
	if w.Code != http.StatusOK {
		t.Fatalf("schema: %d %s", w.Code, w.Body)
	}
	responses := body.Data["schema"].(object)["methods"].(object)[http.MethodPost].(object)["responses"].(object)
	if _, ok := responses["200"]; ok || responses["401"] == nil {
		t.Fatalf("keyless legacy exchange must describe errors only: %s", w.Body)
	}
}

func TestEndpointDiscovery(t *testing.T) {
	repo := &discoveryAccounts{}
	h, err := NewWithAccounts("", repo, AuthConfig{LegacySessionSecret: testSecret})
	if err != nil {
		t.Fatal(err)
	}
	const origin = "https://api.example.test"
	for _, tc := range []struct {
		path, method, auth, allow, query, inputKey string
		codes                                      map[string][]string
	}{
		{"/v1/config/frontend", "GET", "off", "GET, OPTIONS", "", "", map[string][]string{"200": {"000"}}},
		{"/v1/config/time", "GET", "off", "GET, OPTIONS", "", "", map[string][]string{"200": {"000"}, "429": {"321", "314"}}},
		{"/v1/config", "GET", "off", "GET, OPTIONS", "v", "", map[string][]string{"200": {"000", "384"}, "403": {"387"}, "400": {"059"}}},
		{"/v1/auth/login", "POST", "off", "OPTIONS, POST", "partial_allowed", "credentials", map[string][]string{"200": {"014"}, "422": {"269"}}},
		{"/v1/auth/register", "POST", "off", "OPTIONS, POST", "partial_allowed", "user", map[string][]string{"201": {"039"}, "422": {"269"}}},
		{"/v1/auth/new-refresh", "POST", "bearer", "OPTIONS, POST", "", "", map[string][]string{"200": {"036"}, "400": {"139"}}},
		{"/v1/auth/logout", "POST", "bearer", "OPTIONS, POST", "", "", map[string][]string{"200": {"034"}, "401": {"167", "170", "177"}}},
	} {
		t.Run(tc.path, func(t *testing.T) {
			auth := "Bearer invalid-test-token" // public OPTIONS ignores unrelated Authorization
			if tc.auth == "bearer" {
				auth = "Bearer valid-test-token"
			}
			// Ingress may terminate TLS while forwarding plain HTTP to Go.
			w, body := discoveryRequest(t, h, "OPTIONS", "http://backend.example.test"+tc.path, auth)
			wantURL := serviceSchemaPrefix + tc.path
			header := w.Header()
			functionHeader, functions := "none", []any{}
			if tc.path == clientConfigPath {
				functionHeader, functions = "GET.x-client-version", []any{"GET.x-client-version"}
			}
			if w.Code != 200 || body.Code != "000" || header.Get("Allow") != tc.allow || header.Get("Cursed-Auth") != tc.auth ||
				header.Get("Cache-Control") != "private, no-store" || header.Get("Cursed-Schema-Url") != wantURL ||
				header.Get("Cursed-Supported-Functions") != functionHeader || header.Get("Access-Control-Allow-Origin") != "" {
				t.Fatalf("OPTIONS: %d %v %s", w.Code, header, w.Body)
			}
			methods := strings.Split(tc.allow, ", ")
			if !reflect.DeepEqual(body.Data["endpoint"], object{"path": tc.path, "methods": []any{methods[0], methods[1]}, "supported_functions": functions}) {
				t.Fatalf("unexpected endpoint: %s", w.Body)
			}
			if tc.auth == "off" {
				auth = ""
			}
			w, body = discoveryRequest(t, h, "GET", origin+wantURL, auth)
			if w.Code != 200 || body.Code != "000" || w.Header().Get("Cache-Control") != "private, no-store" ||
				body.Metadata["request_id"] != w.Header().Get("Cursed-Request-Id") {
				t.Fatalf("schema: %d %v %s", w.Code, w.Header(), w.Body)
			}
			schema := body.Data["schema"].(object)
			operations := schema["methods"].(object)
			if schema["path_template"] != tc.path || !reflect.DeepEqual(schema["path_parameters"], object{}) || len(operations) != 1 || operations[tc.method] == nil {
				t.Fatalf("unexpected schema: %s", w.Body)
			}
			operation := operations[tc.method].(object)
			responses := operation["responses"].(object)
			for status, want := range tc.codes {
				var got []string
				for _, value := range responses[status].([]any) {
					got = append(got, value.(object)["code"].(string))
				}
				if !reflect.DeepEqual(got, want) {
					t.Errorf("HTTP %s codes = %v, want %v", status, got, want)
				}
			}
			if tc.query != "" && operation["query"].(object)[tc.query].(object)["required"] != false {
				t.Fatalf("missing optional query %q: %v", tc.query, operation["query"])
			}
			if tc.inputKey == "" {
				if operation["request"] != nil {
					t.Fatalf("bodyless action advertises a request body: %v", operation["request"])
				}
				return
			}
			request := operation["request"].(object)
			properties := request["body_schema"].(object)["properties"].(object)
			input := properties["data"].(object)["properties"].(object)[tc.inputKey].(object)
			fields := input["properties"].(object)
			if request["required"] != true || fields["password"].(object)["writeOnly"] != true || fields["email"].(object)["format"] != "email" ||
				(tc.inputKey == "user") != (fields["surname"] != nil) {
				t.Fatalf("unexpected request shape: %v", request)
			}
		})
	}
	if repo.lookups != 4 || repo.gotToken != "" || repo.logoutID != 0 || repo.email != "" {
		t.Fatalf("discovery unexpectedly called an operational handler: %+v", repo)
	}
}

func TestEndpointDiscoveryDoesNotUseLoginBudget(t *testing.T) {
	s, err := newServer("", func() time.Time { return time.Unix(1_750_000_000, 0) }, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.registerAuth(&stubAccounts{}); err != nil {
		t.Fatal(err)
	}
	const path = "/v1/auth/login"
	for range 6 {
		for method, target := range map[string]string{"OPTIONS": path, "GET": serviceSchemaPrefix + path} {
			w, body := discoveryRequest(t, s, method, target, "")
			if w.Code != 200 || body.Code != "000" {
				t.Fatalf("discovery unexpectedly rate limited: %d %s", w.Code, w.Body)
			}
		}
	}
	for i := range 6 {
		w, body := discoveryRequest(t, s, "POST", path, "")
		status, code := 415, "264"
		if i == 5 {
			status, code = 429, "319"
		}
		if w.Code != status || body.Code != code {
			t.Fatalf("POST %d: %d %s", i+1, w.Code, w.Body)
		}
	}
}

func TestEndpointDiscoveryAuthAndMissingRoutes(t *testing.T) {
	for _, withAccounts := range []bool{false, true} {
		var h http.Handler
		var err error
		if withAccounts {
			h, err = NewWithAccounts("", &discoveryAccounts{}, AuthConfig{})
		} else {
			h, err = New("")
		}
		if err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			method, path, auth, code, allow string
			status                          int
			accountsOnly                    bool
		}{
			{"GET", serviceSchemaPrefix + "/v1/config", "Bearer bad", "167", "", 401, false},
			{"POST", serviceSchemaPrefix + "/v1/config", "", "226", "GET", 405, false},
			{"OPTIONS", "/v1/config/frontend/supported_streams", "", "217", "", 404, false},
			{"GET", serviceSchemaPrefix + "/v1/config/frontend/supported_streams", "", "217", "", 404, false},
			{"OPTIONS", "/v1/auth/not-a-route", "", "217", "", 404, false},
			{"OPTIONS", "/v1/auth/logout", "", "000", "OPTIONS, POST", 200, true},
			{"OPTIONS", "/v1/auth/new-refresh?token=valid-test-token", "Bearer bad", "000", "OPTIONS, POST", 200, true},
			{"GET", serviceSchemaPrefix + "/v1/auth/logout", "", "177", "", 401, true},
			{"GET", serviceSchemaPrefix + "/v1/auth/new-refresh", "Bearer expired-test-token", "170", "", 401, true},
			{"GET", serviceSchemaPrefix + "/v1/auth/login", "Bearer bad", "167", "", 401, true},
			{"GET", "/v1/auth/login", "Bearer bad", "226", "OPTIONS, POST", 405, true},
		} {
			status, code, allow := tc.status, tc.code, tc.allow
			if tc.accountsOnly && !withAccounts {
				status, code, allow = 404, "217", ""
			}
			w, body := discoveryRequest(t, h, tc.method, tc.path, tc.auth)
			if w.Code != status || body.Code != code || w.Header().Get("Allow") != allow || w.Header().Get("Cursed-Schema-Url") != "" ||
				(status == 401 && w.Header().Get("WWW-Authenticate") != "Bearer") ||
				(status >= 400 && body.Data["schema"] != nil) {
				t.Errorf("accounts=%v %s %s: %d %v %s", withAccounts, tc.method, tc.path, w.Code, w.Header(), w.Body)
			}
		}
	}
}
