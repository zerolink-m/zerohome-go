package httpapi

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/zerolink-m/zerohome-go/internal/media/onvif"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const (
	ptzFixturePath = "/v1/cams/42/ptz"
	ptzFixtureMove = `{"data":{"ptz":{"pan":0.5}}}`
)

func ptzFixtureTestServer(t *testing.T, repo *localHLSTestRepo) *server {
	t.Helper()
	s := localHLSTestServer(t, repo, nil)
	if err := s.registerPTZFixtureCodes(); err != nil {
		t.Fatal(err)
	}
	return s
}

func ptzFixtureRequest(t *testing.T, s *server, f *ptzFixture, method, path, auth, body string) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("User-Agent", "fixture-UA")
	r.Header.Set("Content-Type", "application/json")
	if auth != "" {
		r.Header.Set("Authorization", "Bearer "+auth)
	}
	w := httptest.NewRecorder()
	s.fixturePTZ = f
	s.ServeHTTP(w, r)
	return w
}

func TestPTZFixtureLocalSOAP(t *testing.T) {
	const start = `<s:Envelope xmlns:s="http://www.w3.org/2003/05/soap-envelope" xmlns:m="http://www.onvif.org/ver10/media/wsdl" xmlns:p="http://www.onvif.org/ver20/ptz/wsdl" xmlns:t="http://www.onvif.org/ver10/schema"><s:Body>`
	const end = `</s:Body></s:Envelope>`
	type call struct{ action, path, body string }
	calls := make(chan call, 12)
	synthetic := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		action := strings.Trim(r.Header.Get("SOAPAction"), `"`)
		body, err := io.ReadAll(r.Body)
		if err != nil || r.Method != "POST" || r.Header.Get("Authorization") != "" || r.URL.RawQuery != "" {
			t.Error("unexpected fixture request")
		}
		select {
		case calls <- call{action, r.URL.Path, string(body)}:
		default:
			t.Error("too many SOAP calls")
		}
		switch action {
		case onvif.GetProfilesAction:
			io.WriteString(w, start+`<m:GetProfilesResponse><m:Profiles token="first&amp;fixture"><t:PTZConfiguration token="cfg"/></m:Profiles><m:Profiles token="second"><t:PTZConfiguration token="other"/></m:Profiles></m:GetProfilesResponse>`+end)
		case onvif.GetStatusAction:
			io.WriteString(w, start+`<p:GetStatusResponse><p:PTZStatus><t:Position><t:PanTilt x="0.25" y="-0.5"/><t:Zoom x="0.75"/></t:Position></p:PTZStatus></p:GetStatusResponse>`+end)
		case onvif.AbsoluteMoveAction:
			w.WriteHeader(http.StatusAccepted)
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer synthetic.Close()
	transport := &http.Transport{}
	defer transport.CloseIdleConnections()
	client, err := onvif.NewClient(onvif.ClientConfig{MediaEndpoint: synthetic.URL + "/synthetic/media", PTZEndpoint: synthetic.URL + "/synthetic/ptz"}, transport)
	if err != nil {
		t.Fatal(err)
	}
	repo := &localHLSTestRepo{}
	s := ptzFixtureTestServer(t, repo)
	var principals []int64
	f := &ptzFixture{cameraID: 42, client: client, authorize: func(_ context.Context, p store.Principal, id int64) (bool, error) {
		principals = append(principals, p.UserID)
		return id == 42, nil
	}}
	w := ptzFixtureRequest(t, s, f, "GET", ptzFixturePath+"?token=junk", localHLSTestSession, "")
	env := checkSessionItemEnvelope(t, w, 200, "000")
	assertSessionItemJSON(t, env["data"], `{"ptz":{"pan":0.25,"tilt":-0.5,"zoom":0.75}}`)
	if w.Header().Get("Cache-Control") != "private, no-store" {
		t.Fatal("credentialed PTZ response must not be cached")
	}

	share := localHLSTestShare(t, "stream", 42, 1100)
	q := "?token=wrong&token=" + url.QueryEscape(dashShareAccessFixture(share))
	w = ptzFixtureRequest(t, s, f, "POST", ptzFixturePath+q, "", ptzFixtureMove)
	env = checkSessionItemEnvelope(t, w, 200, "000")
	assertSessionItemJSON(t, env["data"], `{"ptz":{"id":42,"pan":0.5,"tilt":null,"zoom":null}}`)
	w = ptzFixtureRequest(t, s, f, "POST", ptzFixturePath, share, `{"data":{"ptz":{"pan":"-1","tilt":null,"zoom":true}}}`)
	env = checkSessionItemEnvelope(t, w, 200, "000")
	assertSessionItemJSON(t, env["data"], `{"ptz":{"id":42,"pan":-1,"tilt":null,"zoom":1}}`)
	if len(principals) != 3 || principals[0] != 5 || principals[1] != 0 || principals[2] != 0 || repo.sessionCalls != 1 || repo.shareCalls != 2 {
		t.Fatalf("unexpected access: principals %v, session checks %d, share checks %d", principals, repo.sessionCalls, repo.shareCalls)
	}
	want := []string{onvif.GetProfilesAction, onvif.GetStatusAction, onvif.GetProfilesAction, onvif.GetStatusAction, onvif.AbsoluteMoveAction, onvif.GetProfilesAction, onvif.GetStatusAction, onvif.AbsoluteMoveAction}
	if len(calls) != len(want) {
		t.Fatalf("got %d SOAP calls, want %d", len(calls), len(want))
	}
	for i, action := range want {
		got := <-calls
		path := "/synthetic/ptz"
		if action == onvif.GetProfilesAction {
			path = "/synthetic/media"
		} else if !strings.Contains(got.body, `<ptz:ProfileToken>first&amp;fixture</ptz:ProfileToken>`) {
			t.Fatalf("call %d did not use the first profile", i)
		}
		if got.action != action || got.path != path {
			t.Fatalf("call %d: %s %s, want %s %s", i, got.action, got.path, action, path)
		}
		if i == 4 && !strings.Contains(got.body, `<tt:PanTilt x="0.5" y="-0.5"/><tt:Zoom x="0.75"/>`) ||
			i == 7 && !strings.Contains(got.body, `<tt:PanTilt x="-1" y="-0.5"/><tt:Zoom x="1"/>`) {
			t.Fatalf("call %d did not merge omitted axes", i)
		}
	}
}

type ptzFixtureStub struct {
	profiles                              []onvif.Profile
	position                              onvif.Position
	profilesErr, statusErr, moveErr       error
	profilesCalls, statusCalls, moveCalls int
}

func (c *ptzFixtureStub) GetProfiles(context.Context) ([]onvif.Profile, error) {
	c.profilesCalls++
	return c.profiles, c.profilesErr
}

func (c *ptzFixtureStub) GetStatus(context.Context, string) (onvif.Position, error) {
	c.statusCalls++
	return c.position, c.statusErr
}

func (c *ptzFixtureStub) AbsoluteMove(context.Context, string, onvif.Position) error {
	c.moveCalls++
	return c.moveErr
}

func TestPTZFixtureRejectsBeforeSOAP(t *testing.T) {
	share := localHLSTestShare(t, "stream", 42, 1100)
	for _, tc := range []struct {
		name, method, path, auth, body, code string
		status, authorizeCalls               int
		shareErr, cameraErr, sessionErr      error
	}{
		{name: "anonymous", code: "177", status: 401},
		{name: "bad header wins", auth: "junk", path: ptzFixturePath + "?token=" + share, code: "167", status: 401},
		{name: "session UA mismatch", auth: localHLSTestSession, sessionErr: store.ErrUserAgentMismatch, code: "167", status: 401},
		{name: "wrong share kind", auth: localHLSTestShare(t, "record", 42, 1100), code: "167", status: 401},
		{name: "wrong share camera", path: "/v1/cams/43/ptz", auth: share, code: "167", status: 401},
		{name: "expired share", auth: localHLSTestShare(t, "stream", 42, 1000), code: "170", status: 401},
		{name: "revoked share cannot move", auth: share, shareErr: store.ErrShareNotFound, method: "POST", body: ptzFixtureMove, code: "167", status: 401},
		{name: "session camera mismatch", path: "/v1/cams/43/ptz", auth: localHLSTestSession, code: "215", status: 404},
		{name: "hidden camera", auth: localHLSTestSession, cameraErr: store.ErrCameraNotFound, code: "215", status: 404, authorizeCalls: 1},
		{name: "share camera no longer available", auth: share, cameraErr: store.ErrCameraNotFound, code: "215", status: 404, authorizeCalls: 1},
		{name: "not configured", auth: localHLSTestSession, code: "388", status: 409, authorizeCalls: 1},
		{name: "invalid ID", path: "/v1/cams/nope/ptz", auth: localHLSTestSession, code: "269", status: 422},
		{name: "missing envelope", method: "POST", body: `{"pan":0.5}`, code: "269", status: 422},
		{name: "empty body", method: "POST", code: "073", status: 400},
		{name: "trailing JSON", method: "POST", body: ptzFixtureMove + `{}`, code: "063", status: 400},
		{name: "command must be object", method: "POST", body: `{"data":{"ptz":[]}}`, code: "269", status: 422},
		{name: "unknown command field", method: "POST", body: `{"data":{"ptz":{"pan":0,"endpoint":"ignored"}}}`, code: "269", status: 422},
		{name: "no supplied axis", method: "POST", body: `{"data":{"ptz":{"pan":null}}}`, code: "269", status: 422},
		{name: "nonfinite and hexadecimal", method: "POST", body: `{"data":{"ptz":{"pan":"NaN","tilt":1e999,"zoom":"0x1p0"}}}`, code: "269", status: 422},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &localHLSTestRepo{sessionErr: tc.sessionErr, shareErr: tc.shareErr}
			s := ptzFixtureTestServer(t, repo)
			client := &ptzFixtureStub{}
			checks := 0
			f := &ptzFixture{cameraID: 42, client: client, authorize: func(context.Context, store.Principal, int64) (bool, error) {
				checks++
				return false, tc.cameraErr
			}}
			method, path := tc.method, tc.path
			if method == "" {
				method = http.MethodGet
			}
			if path == "" {
				path = ptzFixturePath
			}
			w := ptzFixtureRequest(t, s, f, method, path, tc.auth, tc.body)
			checkSessionItemEnvelope(t, w, tc.status, tc.code)
			if checks != tc.authorizeCalls || client.profilesCalls != 0 || client.statusCalls != 0 || client.moveCalls != 0 {
				t.Fatalf("unexpected checks/calls: %d / %d %d %d", checks, client.profilesCalls, client.statusCalls, client.moveCalls)
			}
		})
	}
}

func TestPTZFixtureRejectsInvalidTargetsAndRedactsErrors(t *testing.T) {
	const secret = "synthetic private backend details"
	profile := onvif.Profile{Token: "fixture", PTZConfigurationToken: "config"}
	for _, tc := range []struct {
		name, body, code string
		subject          *ptzFixtureStub
		status, moves    int
	}{
		{"first profile not configured", ptzFixtureMove, "388", &ptzFixtureStub{profiles: []onvif.Profile{{Token: "no-config"}, profile}}, 409, 0},
		{"supplied axis outside range", `{"data":{"ptz":{"zoom":-0.1}}}`, "059", &ptzFixtureStub{profiles: []onvif.Profile{profile}}, 400, 0},
		{"inherited axis outside range", ptzFixtureMove, "059", &ptzFixtureStub{profiles: []onvif.Profile{profile}, position: onvif.Position{Tilt: 1.1}}, 400, 0},
		{"get profiles auth rejection", ptzFixtureMove, "401", &ptzFixtureStub{profilesErr: errors.Join(onvif.ErrAuthRejected, errors.New(secret))}, 409, 0},
		{"status timeout", ptzFixtureMove, "402", &ptzFixtureStub{profiles: []onvif.Profile{profile}, statusErr: onvif.ErrTimeout}, 409, 0},
		{"failed move", ptzFixtureMove, "363", &ptzFixtureStub{profiles: []onvif.Profile{profile}, moveErr: errors.New(secret)}, 502, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := ptzFixtureTestServer(t, &localHLSTestRepo{})
			f := &ptzFixture{cameraID: 42, client: tc.subject, authorize: func(context.Context, store.Principal, int64) (bool, error) { return true, nil }}
			w := ptzFixtureRequest(t, s, f, "POST", ptzFixturePath, localHLSTestSession, tc.body)
			checkSessionItemEnvelope(t, w, tc.status, tc.code)
			if tc.subject.profilesCalls != 1 || tc.subject.moveCalls != tc.moves || strings.Contains(w.Body.String(), secret) {
				t.Fatal("unexpected number of ONVIF calls or leaked details")
			}
		})
	}
}

func TestPTZFixtureDisabledAndMoveBudget(t *testing.T) {
	s := ptzFixtureTestServer(t, &localHLSTestRepo{})
	r := httptest.NewRequest("GET", ptzFixturePath, nil)
	if s.servePTZFixture(httptest.NewRecorder(), r, nil) {
		t.Fatal("PTZ must decline requests without an injected fixture")
	}
	client := &ptzFixtureStub{profiles: []onvif.Profile{{Token: "one", PTZConfigurationToken: "config"}}}
	f := &ptzFixture{cameraID: 42, client: client, authorize: func(context.Context, store.Principal, int64) (bool, error) { return true, nil }}
	for i := 0; i < 15; i++ {
		checkSessionItemEnvelope(t, ptzFixtureRequest(t, s, f, "POST", ptzFixturePath, localHLSTestSession, ptzFixtureMove), 200, "000")
	}
	checkSessionItemEnvelope(t, ptzFixtureRequest(t, s, f, "POST", ptzFixturePath, localHLSTestSession, ptzFixtureMove), 429, "321")
	checkSessionItemEnvelope(t, ptzFixtureRequest(t, s, f, "GET", ptzFixturePath, localHLSTestSession, ""), 200, "000")
	if client.moveCalls != 15 {
		t.Fatalf("got %d moves, want 15", client.moveCalls)
	}
}
