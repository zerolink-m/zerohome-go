package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const testSecret = "unit-test-legacy-key"

func TestClientIPTrust(t *testing.T) {
	for _, tc := range []struct {
		trust              bool
		peer, header, want string
	}{
		{false, "127.0.0.1:1234", "192.0.2.1", "127.0.0.1"},
		{true, "172.17.1.1:1234", "192.0.2.1", "192.0.2.1"},
		{true, "[::1]:1234", "2001:db8:0::1", "2001:db8::1"},
		{true, "203.0.113.1:1234", "192.0.2.1", "203.0.113.1"},
		{true, "127.0.0.1:1234", "192.0.2.1, 192.0.2.2", "127.0.0.1"},
	} {
		s := &server{authConfig: AuthConfig{TrustProxyRealIP: tc.trust}}
		r := httptest.NewRequest("GET", "/", nil)
		r.RemoteAddr = tc.peer
		r.Header.Set("X-Real-IP", tc.header)
		if got := s.clientIP(r); got != tc.want {
			t.Errorf("clientIP(%s, %q, trust=%v) = %s, want %s", tc.peer, tc.header, tc.trust, got, tc.want)
		}
	}
}

func TestLegacyVerification(t *testing.T) {
	s, err := newServer("", time.Now, nil)
	if err != nil {
		t.Fatal(err)
	}
	s.authConfig.LegacySessionSecret = testSecret
	now := time.Unix(1_700_000_000, 0)
	for _, tc := range []struct {
		name, code string
		method     jwt.SigningMethod
		key        any
		claims     jwt.MapClaims
	}{
		{"current", "", jwt.SigningMethodHS256, []byte(testSecret), jwt.MapClaims{"uid": 7, "sid": 9, "iat": now.Unix() - 10, "exp": now.Unix() + 60}},
		{"expired", "170", jwt.SigningMethodHS256, []byte(testSecret), jwt.MapClaims{"uid": 7, "sid": 9, "iat": now.Unix() - 30, "exp": now.Unix()}},
		{"missing exp", "167", jwt.SigningMethodHS256, []byte(testSecret), jwt.MapClaims{"uid": 7, "sid": 9, "iat": now.Unix()}},
		{"foreign algorithm", "174", jwt.SigningMethodHS512, []byte(testSecret), jwt.MapClaims{}},
		{"unsigned", "174", jwt.SigningMethodNone, jwt.UnsafeAllowNoneSignatureType, jwt.MapClaims{}},
		{"wrong key", "172", jwt.SigningMethodHS256, []byte("other"), jwt.MapClaims{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := jwt.NewWithClaims(tc.method, tc.claims).SignedString(tc.key)
			if err != nil {
				t.Fatal(err)
			}
			uid, sid, err := s.verifyLegacy(raw, now)
			if tc.code == "" {
				if err != nil || uid != 7 || sid != 9 {
					t.Fatalf("got %d %d %v", uid, sid, err)
				}
				return
			}
			var ce *cursedapi.Error
			if !errors.As(err, &ce) || s.api.Profile.Code(ce.Name).Number != tc.code {
				t.Fatalf("got %v, want %s", err, tc.code)
			}
		})
	}
}

type stubAccounts struct {
	stubSessions
	email, password string
	logoutID        int64
}

func (s *stubAccounts) Login(_ context.Context, email, password, _, _ string, _ time.Time) (string, error) {
	s.email, s.password = email, password
	if password == "bad" {
		return "", store.ErrBadCredentials
	}
	return "opaque-token", nil
}
func (*stubAccounts) Register(context.Context, string, string, string, string, string, string, time.Time) (int64, string, error) {
	return 7, "opaque-token", nil
}
func (*stubAccounts) RefreshLegacy(context.Context, int64, int64, string, string, time.Time) (string, error) {
	return "new-token", nil
}
func (s *stubAccounts) Logout(_ context.Context, p store.Principal) error {
	s.logoutID = p.SessionID
	return nil
}

func TestAuthActions(t *testing.T) {
	repo := &stubAccounts{stubSessions: stubSessions{p: store.Principal{SessionID: 9, UserID: 7}}}
	h, err := NewWithAccounts("", repo, AuthConfig{LegacySessionSecret: testSecret})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		path, auth, body, code string
		status                 int
	}{
		{"login", "", `{"data":{"credentials":{"email":"Owner@Example.COM","password":"good"}}}`, "014", 200},
		{"login", "", `{"data":{"credentials":{"email":"Owner@Example.COM","password":"bad"}}}`, "113", 400},
		{"login", "", `{"data":{"credentials":{"email":"Owner@Example.COM","password":{"never-echo":"secret"}}}}`, "269", 422},
		{"register", "", `{"data":{"user":{"name":"N","surname":"S","email":"user@example.com","password":"ok"}}}`, "039", 201},
		{"new-refresh", "Bearer not-a-jwt", "", "139", 400},
		{"logout", "", "", "177", 401},
		{"logout", "Bearer opaque-token", "", "034", 200},
	} {
		r := httptest.NewRequest("POST", authPrefix+tc.path, strings.NewReader(tc.body))
		r.Header.Set("Content-Type", "application/json")
		if tc.auth != "" {
			r.Header.Set("Authorization", tc.auth)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		var body struct {
			Code string `json:"code"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if body.Code != tc.code || w.Code != tc.status || strings.Contains(w.Body.String(), "never-echo") {
			t.Fatalf("%s: %d %s", tc.path, w.Code, w.Body)
		}
		if tc.code == "014" && (repo.email != "owner@example.com" || repo.password != "good") {
			t.Fatal("validated credentials not passed to store")
		}
	}
	if repo.logoutID != 9 {
		t.Fatal("authenticated session was not logged out")
	}
}
