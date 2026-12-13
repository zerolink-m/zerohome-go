package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const iceTestSecret = "synthetic-turn-secret"

type iceSessionRepo struct {
	SessionRepository
	checkSession func(context.Context, string, string, time.Time) (store.Principal, error)
}

func (r iceSessionRepo) AuthenticateRequest(ctx context.Context, raw, ua string, now time.Time) (store.Principal, error) {
	return r.checkSession(ctx, raw, ua, now)
}

type iceShareRepo struct {
	iceSessionRepo
	shareAccessCheckFunc
}

func iceTestRequest(s *server, method, path, auth string) (*httptest.ResponseRecorder, bool) {
	r := httptest.NewRequest(method, path, nil)
	r.Header.Set("Authorization", auth)
	r.Header.Set("User-Agent", "TestBrowser/4")
	info := requestInfo{id: "test", start: s.now(), overrides: make(http.Header)}
	r = r.WithContext(context.WithValue(r.Context(), requestKey{}, info))
	w := httptest.NewRecorder()
	handled := s.serveWebRTCICE(&responseWriter{ResponseWriter: w, info: info, now: s.now}, r)
	return w, handled
}

func TestWebRTCICEAuthorization(t *testing.T) {
	const sessionToken = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopq"
	now := time.Unix(1000, 0)
	stream := store.ShareScope{Type: "stream", DeviceType: "cams", DeviceID: 42}
	sign := func(scope store.ShareScope, expiry int64, secret string) string {
		t.Helper()
		claims := jwt.MapClaims{"sha_id": 7, "user_id": 10, "type": scope.Type, "device_type": scope.DeviceType, "device_id": scope.DeviceID, "iat": 950, "exp": expiry}
		if scope.Filename != "" {
			claims["filename"] = scope.Filename
		}
		raw, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(secret))
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	live := sign(stream, 1060, shareAccessTestSecret)
	for _, tc := range []struct {
		name, auth, query, method  string
		status, sessionDB, shareDB int
		code                       string
		sessionErr, shareErr       error
		shareUnsupported           bool
		advanceClock               bool
	}{
		{name: "active session", auth: "Bearer " + sessionToken, status: 200, code: "000", sessionDB: 1},
		{name: "expired session", auth: "Bearer " + sessionToken, status: 401, code: "170", sessionDB: 1, sessionErr: store.ErrTokenExpired},
		{name: "UA mismatch", auth: "Bearer " + sessionToken, status: 401, code: "167", sessionDB: 1, sessionErr: store.ErrUserAgentMismatch},
		{name: "invalid session", auth: "Bearer " + sessionToken, status: 401, code: "167", sessionDB: 1, sessionErr: store.ErrTokenInvalid},
		{name: "session DB unavailable", auth: "Bearer " + sessionToken, status: 500, code: "332", sessionDB: 1, sessionErr: store.ErrNoDB},
		{name: "active stream share", auth: "Bearer " + live, status: 200, code: "000", shareDB: 1},
		{name: "revoked or row scope mismatch", auth: "Bearer " + live, status: 401, code: "167", shareDB: 1, shareErr: store.ErrShareNotFound},
		{name: "share DB fails closed", auth: "Bearer " + live, status: 500, code: "332", shareDB: 1, shareErr: errors.New(iceTestSecret)},
		{name: "unsupported share repository", auth: "Bearer " + live, status: 500, code: "332", shareUnsupported: true},
		{name: "record share", auth: "Bearer " + sign(store.ShareScope{Type: "record", DeviceType: "cams", DeviceID: 42, Filename: "test.mp4"}, 1060, shareAccessTestSecret), status: 401, code: "167"},
		{name: "switch share", auth: "Bearer " + sign(store.ShareScope{Type: "device_use", DeviceType: "switches", DeviceID: 42}, 1060, shareAccessTestSecret), status: 401, code: "167"},
		{name: "expired share", auth: "Bearer " + sign(stream, 1000, shareAccessTestSecret), status: 401, code: "170"},
		{name: "share expires during DB scope check", auth: "Bearer " + live, status: 401, code: "170", shareDB: 1, advanceClock: true},
		{name: "wrong share signing key", auth: "Bearer " + sign(stream, 1060, "legacy-session-key"), status: 401, code: "167"},
		{name: "dashed share header", auth: "Bearer " + dashShareAccessFixture(live), status: 401, code: "167"},
		{name: "query credential not accepted", query: "?token=" + live, status: 401, code: "177"},
		{name: "unsupported auth scheme", auth: "Basic x", query: "?token=" + live, status: 401, code: "167"},
		{name: "HEAD issues nothing", auth: "Bearer " + live, method: http.MethodHead, status: 405, code: "226"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := now
			var sessionDB, shareDB int
			sr := iceSessionRepo{checkSession: func(_ context.Context, raw, ua string, ts time.Time) (store.Principal, error) {
				sessionDB++
				if raw != sessionToken || ua != "TestBrowser/4" || ts != now {
					t.Fatal("unexpected session auth parameters")
				}
				return store.Principal{UserID: 10, SessionID: 1, Role: "user"}, tc.sessionErr
			}}
			var repo SessionRepository = sr
			if !tc.shareUnsupported {
				repo = iceShareRepo{sr, func(_ context.Context, id int64, scope store.ShareScope) error {
					shareDB++
					if id != 7 || scope != stream {
						t.Fatalf("checked unexpected sharing row: id %d, scope %#v", id, scope)
					}
					if tc.advanceClock {
						clock = time.Unix(1060, 0)
					}
					return tc.shareErr
				}}
			}
			s, err := newServer("", func() time.Time { return clock }, repo)
			if err != nil {
				t.Fatal(err)
			}
			s.authConfig = AuthConfig{ShareSecret: shareAccessTestSecret, LegacySessionSecret: "legacy-session-key", WebRTCICE: store.WebRTCICEConfig{
				STUNServer: "stun:stun.example.invalid", TURNServer: "turn:turn.example.invalid", TURNSecret: iceTestSecret, CredentialTTLSeconds: 120,
			}}
			method := tc.method
			if method == "" {
				method = http.MethodGet
			}
			w, handled := iceTestRequest(s, method, webRTCICEPath+tc.query, tc.auth)
			if !handled || w.Code != tc.status || w.Header().Get("Cache-Control") != "private, no-store" || strings.Contains(w.Body.String(), iceTestSecret) || sessionDB != tc.sessionDB || shareDB != tc.shareDB {
				t.Fatalf("response %d, handled %v, headers %v, body %s; auth calls session=%d share=%d", w.Code, handled, w.Header(), w.Body, sessionDB, shareDB)
			}
			if method == http.MethodHead {
				if w.Body.Len() != 0 || w.Header().Get("Allow") != "GET" || w.Header().Get("Cursed-Code") != tc.code {
					t.Fatalf("unexpected HEAD response: %v %s", w.Header(), w.Body)
				}
				return
			}
			var body struct {
				Code string `json:"code"`
				Data struct {
					ICE store.WebRTCICE `json:"ice"`
				} `json:"data"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || body.Code != tc.code {
				t.Fatalf("unexpected envelope (%v): %s", err, w.Body)
			}
			if tc.status != http.StatusOK {
				if strings.Contains(w.Body.String(), "ice_servers") || strings.Contains(w.Body.String(), "credential") {
					t.Fatalf("denial exposed ICE configuration: %s", w.Body)
				}
				return
			}
			wantTTL, wantUser := int64(120), "1120"
			if tc.shareDB != 0 {
				wantTTL, wantUser = 60, "1060"
			}
			ice := body.Data.ICE
			if len(ice.Servers) != 2 || ice.TTL != wantTTL || ice.Servers[1].Username != wantUser || ice.Servers[1].Credential == "" {
				t.Fatalf("unexpected ICE data: %s", w.Body)
			}
		})
	}
}

func TestWebRTCICERateLimitBeforeAuth(t *testing.T) {
	now := time.Unix(1000, 0)
	var calls int
	s, err := newServer("", func() time.Time { return now }, iceSessionRepo{checkSession: func(context.Context, string, string, time.Time) (store.Principal, error) {
		calls++
		return store.Principal{}, store.ErrTokenInvalid
	}})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 60; i++ {
		w, handled := iceTestRequest(s, http.MethodGet, webRTCICEPath, "Bearer invalid-opaque")
		if !handled || w.Code != http.StatusUnauthorized {
			t.Fatalf("request %d: %d %s", i, w.Code, w.Body)
		}
	}
	w, handled := iceTestRequest(s, http.MethodGet, webRTCICEPath, "Bearer invalid-opaque")
	if !handled || w.Code != http.StatusTooManyRequests || calls != 60 || w.Header().Get("Cursed-Rate-Limit-Policy") != "60;w=60" || w.Header().Get("Retry-After") == "" || !strings.Contains(w.Body.String(), `"code":"321"`) {
		t.Fatalf("rate limit: status %d, auth calls %d, headers %v, body %s", w.Code, calls, w.Header(), w.Body)
	}
}
