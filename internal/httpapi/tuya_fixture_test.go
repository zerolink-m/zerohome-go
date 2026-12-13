package httpapi

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/zerolink-m/zerohome-go/internal/providers/tuya"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const (
	tuyaTestPath   = "/v1/fixtures/tuya/switches/42/state"
	tuyaTestOn     = `{"data":{"state":{"state":1}}}`
	tuyaTestOff    = `{"data":{"state":{"state":0}}}`
	tuyaTestSecret = "do-not-expose-this-provider-secret"
)

var tuyaTestScope = store.ShareScope{Type: "device_use", DeviceType: "switches", DeviceID: 42}

type tuyaFixtureTestRepo struct {
	localHLSTestRepo
	checked int
	failure error
}

func (r *tuyaFixtureTestRepo) CheckShareAccess(_ context.Context, id int64, scope store.ShareScope) error {
	r.checked++
	if id != 7 || scope != tuyaTestScope {
		return store.ErrShareNotFound
	}
	return r.failure
}

func tuyaTestShare(t *testing.T, scope store.ShareScope, expiry int64) string {
	t.Helper()
	claims := jwt.MapClaims{"sha_id": 7, "user_id": 11, "type": scope.Type, "device_type": scope.DeviceType,
		"device_id": scope.DeviceID, "iat": localHLSTestNow.Unix(), "exp": expiry}
	raw, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(shareAccessTestSecret))
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func tuyaTestServer(t *testing.T, repo *tuyaFixtureTestRepo) *server {
	t.Helper()
	s, err := newServer("test", func() time.Time { return localHLSTestNow }, repo)
	if err != nil {
		t.Fatal(err)
	}
	s.authConfig.ShareSecret = shareAccessTestSecret
	return s
}

func tuyaTestFixture(t *testing.T, provider http.HandlerFunc, authorize func(context.Context, store.Principal, int64) error) *tuyaFixture {
	t.Helper()
	f, err := newTuyaFixture(42, provider, authorize)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func tuyaTestRequest(s *server, f *tuyaFixture, method, path, auth, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("User-Agent", "fixture-UA")
	r.Header.Set("Content-Type", "application/json")
	if auth != "" {
		r.Header.Set("Authorization", "Bearer "+auth)
	}
	s.fixtureTuya = f
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func TestTuyaFixtureSignedLocalReadAndControl(t *testing.T) {
	repo := &tuyaFixtureTestRepo{}
	s := tuyaTestServer(t, repo)
	share := tuyaTestShare(t, tuyaTestScope, 1100)
	var state bool
	var calls []string
	var users []int64
	f := tuyaTestFixture(t, func(w http.ResponseWriter, r *http.Request) {
		calls = append(calls, r.Method+" "+r.RequestURI)
		if r.Host != "tuya-fixture.invalid" || r.Header.Get("Authorization") != "" || r.Header.Get("client_id") != "synthetic-access-id" {
			t.Fatal("unexpected local provider host or credentials")
		}
		var body any
		if r.Body != nil {
			raw, err := io.ReadAll(r.Body)
			if err != nil {
				t.Fatal(err)
			}
			body = raw
		}
		tokenPath := r.URL.Path == "/v1.0/token"
		signInput := tuya.Request{Method: r.Method, Path: r.URL.Path, Body: body,
			AccessID: "synthetic-access-id", AccessSecret: "synthetic-access-secret",
			TimestampMS: r.Header.Get("t"), Nonce: r.Header.Get("nonce"), AccessToken: r.Header.Get("access_token"), TokenEndpoint: tokenPath}
		if tokenPath {
			signInput.Query = map[string]any{"grant_type": 1}
		}
		signed, err := tuya.SignRequest(signInput)
		if err != nil || signed.Target != r.RequestURI || r.Header.Get("sign") != signed.Headers["sign"] ||
			(!tokenPath && signInput.AccessToken != "synthetic-token") || (tokenPath && signInput.AccessToken != "") {
			t.Fatal("incorrect local provider signature or token")
		}
		switch r.Method + " " + r.URL.Path {
		case "GET /v1.0/token":
			fmt.Fprint(w, `{"success":true,"result":{"access_token":"synthetic-token"}}`)
		case "GET /v1.0/devices/synthetic-switch/status":
			fmt.Fprintf(w, `{"success":true,"result":[{"code":"other","value":true},{"code":"switch_1","value":%t}]}`, state)
		case "POST /v1.0/devices/synthetic-switch/commands":
			switch string(body.([]byte)) {
			case `{"commands":[{"code":"switch_1","value":true}]}`:
				state = true
			case `{"commands":[{"code":"switch_1","value":false}]}`:
				state = false
			default:
				t.Fatal("expected exactly one synthetic switch command")
			}
			fmt.Fprint(w, `{"success":true,"result":true}`)
		default:
			t.Fatal("unexpected provider route")
		}
	}, func(_ context.Context, p store.Principal, id int64) error {
		if id != 42 {
			t.Fatal("unexpected authorization scope")
		}
		users = append(users, p.UserID)
		return nil
	})

	for _, tc := range []struct{ method, query, auth, body, state string }{
		{"GET", "?token=ignored", localHLSTestSession, "", "0"},
		{"POST", "?token=" + dashShareAccessFixture(share), "", tuyaTestOn, "1"},
		{"GET", "", share, "", "1"},
		{"POST", "", localHLSTestSession, tuyaTestOff, "0"},
	} {
		w := tuyaTestRequest(s, f, tc.method, tuyaTestPath+tc.query, tc.auth, tc.body)
		env := checkSessionItemEnvelope(t, w, 200, "000")
		assertSessionItemJSON(t, env["data"], `{"state":{"state":`+tc.state+`,"state_updated_at":1000}}`)
		if w.Header().Get("Cache-Control") != "private, no-store" {
			t.Fatal("fixture response is cacheable")
		}
	}
	if got := strings.Join(calls, ","); got != "GET /v1.0/token?grant_type=1,GET "+tuyaFixtureStatus+",POST "+tuyaFixtureCommand+",GET "+tuyaFixtureStatus+",POST "+tuyaFixtureCommand {
		t.Fatalf("unexpected provider calls: %v", calls)
	}
	if fmt.Sprint(users) != "[5 0 0 5]" || repo.checked != 2 || repo.sessionCalls != 2 {
		t.Fatalf("unexpected auth: principals %v, share verifications %d, sessions %d", users, repo.checked, repo.sessionCalls)
	}
}

func TestTuyaFixtureRejectsBeforeProvider(t *testing.T) {
	share := tuyaTestShare(t, tuyaTestScope, 1100)
	for _, tc := range []struct {
		name, auth, path, body, code      string
		shareErr, accessErr               error
		status, shareChecks, accessChecks int
	}{
		{name: "real route", path: "/v1/switches/42/state", auth: localHLSTestSession, status: 404},
		{name: "other switch", path: "/v1/fixtures/tuya/switches/43/state", auth: localHLSTestSession, status: 404},
		{name: "noncanonical switch", path: "/v1/fixtures/tuya/switches/%34%32/state", auth: localHLSTestSession, status: 404},
		{name: "missing auth", status: 401, code: "177"},
		{name: "wrong header overrides valid query", auth: "bad", path: tuyaTestPath + "?token=" + share, status: 401, code: "167"},
		{name: "share for camera", auth: tuyaTestShare(t, store.ShareScope{Type: "stream", DeviceType: "cams", DeviceID: 42}, 1100), status: 401, code: "167"},
		{name: "share for other switch", auth: tuyaTestShare(t, store.ShareScope{Type: "device_use", DeviceType: "switches", DeviceID: 43}, 1100), status: 401, code: "167"},
		{name: "expired share", auth: tuyaTestShare(t, tuyaTestScope, 1000), status: 401, code: "170"},
		{name: "revoked share", auth: share, shareErr: store.ErrShareNotFound, status: 401, code: "167", shareChecks: 1},
		{name: "session cannot use switch", auth: localHLSTestSession, accessErr: store.ErrForbidden, status: 404, code: "215", accessChecks: 1},
		{name: "shared switch unavailable", auth: share, accessErr: store.ErrSwitchNotFound, status: 404, code: "215", shareChecks: 1, accessChecks: 1},
		{name: "auth provider error", auth: share, accessErr: errors.New(tuyaTestSecret), status: 500, code: "332", shareChecks: 1, accessChecks: 1},
		{name: "string state", auth: localHLSTestSession, body: `{"data":{"state":{"state":"1"}}}`, status: 422, code: "269", accessChecks: 1},
		{name: "out of range", auth: localHLSTestSession, body: `{"data":{"state":{"state":2}}}`, status: 422, code: "269", accessChecks: 1},
		{name: "extra device metadata", auth: localHLSTestSession, body: `{"data":{"state":{"state":1,"device_id":"` + tuyaTestSecret + `"}}}`, status: 422, code: "269", accessChecks: 1},
		{name: "trailing JSON", auth: localHLSTestSession, body: tuyaTestOn + `{}`, status: 400, code: "063", accessChecks: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &tuyaFixtureTestRepo{failure: tc.shareErr}
			s := tuyaTestServer(t, repo)
			var accesses int
			f := tuyaTestFixture(t, func(http.ResponseWriter, *http.Request) { t.Fatal("unexpected provider request") },
				func(context.Context, store.Principal, int64) error { accesses++; return tc.accessErr })
			if tc.path == "" {
				tc.path = tuyaTestPath
			}
			if tc.body == "" {
				tc.body = tuyaTestOn
			}
			w := tuyaTestRequest(s, f, "POST", tc.path, tc.auth, tc.body)
			if tc.code != "" {
				checkSessionItemEnvelope(t, w, tc.status, tc.code)
			}
			if w.Code != tc.status || accesses != tc.accessChecks || repo.checked != tc.shareChecks || strings.Contains(w.Body.String(), tuyaTestSecret) {
				t.Fatalf("unexpected authorization result: %d %s, access %d, shares %d", w.Code, w.Body, accesses, repo.checked)
			}
		})
	}
}

func TestTuyaFixtureRedactsProviderFailures(t *testing.T) {
	for _, tc := range []struct {
		name, method, response string
		status                 int
	}{
		{"redirect", "GET", tuyaTestSecret, 302},
		{"provider error", "GET", `{"success":false,"msg":"` + tuyaTestSecret + `"}`, 200},
		{"provider command refused", "POST", `{"success":true,"result":false}`, 200},
		{"status with wrong type", "GET", `{"success":true,"result":[{"code":"switch_1","value":"` + tuyaTestSecret + `"}]}`, 200},
		{"status missing switch DP", "GET", `{"success":true,"result":[{"code":"other","value":true}]}`, 200},
		{"status has ambiguous switch DP", "GET", `{"success":true,"result":[{"code":"switch_1","value":true},{"code":"switch_1","value":false}]}`, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := tuyaTestServer(t, &tuyaFixtureTestRepo{})
			calls := 0
			f := tuyaTestFixture(t, func(w http.ResponseWriter, r *http.Request) {
				calls++
				switch r.URL.Path {
				case "/v1.0/token":
					fmt.Fprint(w, `{"success":true,"result":{"access_token":"synthetic-token"}}`)
				case tuyaFixtureCommand, tuyaFixtureStatus:
					w.Header().Set("Location", "https://external.invalid/"+tuyaTestSecret)
					w.WriteHeader(tc.status)
					fmt.Fprint(w, tc.response)
				default:
					t.Fatal("unexpected provider request")
				}
			}, func(context.Context, store.Principal, int64) error { return nil })
			w := tuyaTestRequest(s, f, tc.method, tuyaTestPath, localHLSTestSession, tuyaTestOn)
			env := checkSessionItemEnvelope(t, w, 502, "363")
			assertSessionItemJSON(t, env["data"], `{}`)
			if calls != 2 || w.Header().Get("Location") != "" || strings.Contains(w.Body.String(), tuyaTestSecret) {
				t.Fatal("provider redirect/rejection leaked or was replayed")
			}
		})
	}
}

func TestTuyaFixtureNotWiredByDefault(t *testing.T) {
	s := tuyaTestServer(t, &tuyaFixtureTestRepo{})
	for _, method := range []string{"GET", "POST"} {
		w := httptest.NewRecorder()
		s.ServeHTTP(w, httptest.NewRequest(method, tuyaTestPath, strings.NewReader(tuyaTestOn)))
		checkSessionItemEnvelope(t, w, 404, "217")
	}
}
