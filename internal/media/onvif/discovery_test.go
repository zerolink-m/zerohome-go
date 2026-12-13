package onvif

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
)

const fixtureDevice = "http://127.0.0.1:22873/fixture/device"

func capabilitiesFixture(fields string) string {
	return string(fixture(soap12, "", `<d:GetCapabilitiesResponse xmlns:d="`+device+`"><d:Capabilities><t:Media>`+fields+`</t:Media></d:Capabilities></d:GetCapabilitiesResponse>`))
}

func streamFixture(fields string) string {
	return string(fixture(soap11, "", `<m:GetStreamUriResponse><m:MediaUri>`+fields+`<t:Timeout>PT60S</t:Timeout></m:MediaUri></m:GetStreamUriResponse>`))
}

func TestDiscoverProfileAndStream(t *testing.T) {
	const xaddr = `<t:XAddr>` + fixtureMedia + `</t:XAddr>`
	steps := []struct{ endpoint, action, required, reply string }{
		{fixtureDevice, GetCapabilitiesAction, `<d:Category>Media</d:Category>`, capabilitiesFixture(xaddr)},
		{fixtureMedia, GetProfilesAction, `<media:GetProfiles/>`, string(fixture(soap12, "", `<m:GetProfilesResponse><m:Profiles token="one&amp;&lt;"/><m:Profiles token="two"><t:PTZConfiguration token="ptz"/></m:Profiles></m:GetProfilesResponse>`))},
		{fixtureMedia, GetStreamURIAction, `<media:StreamSetup><tt:Stream>RTP-Unicast</tt:Stream><tt:Transport><tt:Protocol>RTSP</tt:Protocol></tt:Transport></media:StreamSetup><media:ProfileToken>one&amp;&lt;</media:ProfileToken>`, streamFixture(`<t:Uri>rtsp://127.0.0.1:8554/main?a=1&amp;b=2</t:Uri>`)},
	}
	cfg := ClientConfig{DeviceEndpoint: fixtureDevice, MediaEndpoint: fixtureMedia, StreamPort: 8554, Username: fixtureUsername, Password: fixturePassword}
	c, err := NewClient(cfg, fixtureRoundTripper(func(r *http.Request) (*http.Response, error) {
		defer r.Body.Close()
		if len(steps) == 0 {
			t.Fatal("unexpected request")
		}
		step := steps[0]
		steps = steps[1:]
		body, err := io.ReadAll(r.Body)
		if err != nil || r.URL.String() != step.endpoint || r.Method != "POST" || r.Header.Get("SOAPAction") != `"`+step.action+`"` || !strings.Contains(string(body), step.required) {
			t.Fatal("unexpected SOAP request")
		}
		inspectUsernameToken(t, body)
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(step.reply))}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	p, err := c.DiscoverProfile(t.Context())
	if err != nil || p != (Profile{Token: "one&<"}) {
		t.Fatalf("first profile not selected: %v", err)
	}
	uri, err := c.GetStreamURI(t.Context(), p.Token)
	if err != nil || uri != "rtsp://127.0.0.1:8554/main?a=1&b=2" || len(steps) != 0 {
		t.Fatalf("stream retrieval failed: %v", err)
	}
}

func TestDiscoveryScope(t *testing.T) {
	unused := fixtureRoundTripper(func(*http.Request) (*http.Response, error) { t.Fatal("unexpected request"); return nil, nil })
	for _, cfg := range []ClientConfig{
		{DeviceEndpoint: fixtureDevice},
		{DeviceEndpoint: "http://localhost/device", MediaEndpoint: fixtureMedia},
		{DeviceEndpoint: "http://127.0.0.2/device", MediaEndpoint: fixtureMedia},
		{DeviceEndpoint: "http://127.0.0.1/device?secret", MediaEndpoint: fixtureMedia},
	} {
		if _, err := NewClient(cfg, unused); err != ErrBadRequest {
			t.Fatal("invalid discovery configuration accepted")
		}
	}
	c, err := NewClient(ClientConfig{MediaEndpoint: fixtureMedia}, unused)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.DiscoverProfile(t.Context()); err != ErrBadRequest {
		t.Fatal(err)
	}
	if _, err := c.GetStreamURI(t.Context(), ""); err != ErrBadRequest {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := c.GetStreamURI(ctx, "profile"); err != context.Canceled {
		t.Fatal(err)
	}
}

func TestUntrustedDiscoveryReplies(t *testing.T) {
	const addr = `<t:XAddr>` + fixtureMedia + `</t:XAddr>`
	const uri = `<t:Uri>rtsp://127.0.0.1/main</t:Uri>`
	for _, tc := range []struct {
		name   string
		stream bool
		status int
		body   string
		want   error
	}{
		{"redirect", false, 307, "", ErrUnavailable},
		{"wrong path", false, 200, capabilitiesFixture(`<t:XAddr>` + fixtureMedia + `/secret</t:XAddr>`), ErrUnavailable},
		{"other host", false, 200, capabilitiesFixture(`<t:XAddr>http://127.0.0.2/secret</t:XAddr>`), ErrUnavailable},
		{"duplicate", false, 200, capabilitiesFixture(addr + addr), ErrUnavailable},
		{"missing", false, 200, capabilitiesFixture(""), ErrUnavailable},
		{"auth", true, 401, "secret", ErrAuthRejected},
		{"overflow", true, 200, strings.Repeat("x", MaxResponseBytes+1), errLimit},
		{"duplicate uri", true, 200, streamFixture(uri + uri), ErrUnavailable},
		{"wrong namespace", true, 200, streamFixture(`<m:Uri>rtsp://127.0.0.1/main</m:Uri>`), ErrUnavailable},
		{"nested uri", true, 200, streamFixture(`<t:Uri>rtsp://127.0.0.1/main<t:secret/></t:Uri>`), ErrUnavailable},
		{"userinfo", true, 200, streamFixture(`<t:Uri>rtsp://secret@127.0.0.1/main</t:Uri>`), ErrUnavailable},
		{"long uri", true, 200, streamFixture(`<t:Uri>rtsp://127.0.0.1/` + strings.Repeat("x", maxEndpointBytes) + `</t:Uri>`), ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			c, err := NewClient(ClientConfig{DeviceEndpoint: fixtureDevice, MediaEndpoint: fixtureMedia}, fixtureRoundTripper(func(r *http.Request) (*http.Response, error) {
				r.Body.Close()
				calls++
				return &http.Response{StatusCode: tc.status, Header: http.Header{"Location": {fixtureMedia + "/secret"}}, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
			}))
			if err != nil {
				t.Fatal(err)
			}
			if tc.stream {
				var got string
				got, err = c.GetStreamURI(t.Context(), "profile")
				if got != "" {
					t.Fatal("returned untrusted URI")
				}
			} else {
				_, err = c.DiscoverProfile(t.Context())
			}
			if !errors.Is(err, tc.want) || strings.Contains(err.Error(), "secret") || calls != 1 {
				t.Fatalf("unexpected result: %v (%d calls)", err, calls)
			}
		})
	}
}

func TestStreamURIScope(t *testing.T) {
	c, err := NewClient(ClientConfig{MediaEndpoint: fixtureMedia}, fixtureRoundTripper(func(*http.Request) (*http.Response, error) { t.Fatal("unexpected request"); return nil, nil }))
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{"rtsp://127.0.0.1/main", "rtsp://127.0.0.1:554/a%20b"} {
		if !c.validStreamURI(raw) {
			t.Error("rejected pinned URI")
		}
	}
	for _, raw := range []string{"http://127.0.0.1/main", "rtsp://localhost/main", "rtsp://127.0.0.2/main", "rtsp://127.0.0.1:8554/main", "rtsp://127.0.0.1:/main", "rtsp://127.0.0.1@other/main", "rtsp://127.0.0.1/main#fragment", "rtsp://127.0.0.1/a%0d%0ab", "rtsp://127.0.0.1/a?b=%xx", "rtsp://127.0.0.1/a\\b"} {
		if c.validStreamURI(raw) {
			t.Errorf("accepted %q", raw)
		}
	}
}
