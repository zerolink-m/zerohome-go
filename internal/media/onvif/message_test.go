package onvif

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
)

// Synthetic messages use alternate prefixes to test URI-based matching.
func fixture(soap, header, payload string) []byte {
	return []byte(`<e:Envelope xmlns:e="` + soap + `" xmlns:p="http://www.onvif.org/ver20/ptz/wsdl" xmlns:m="http://www.onvif.org/ver10/media/wsdl" xmlns:t="http://www.onvif.org/ver10/schema">` + header + `<e:Body>` + payload + `</e:Body></e:Envelope>`)
}

const moveAck = `<p:AbsoluteMoveResponse/>`

func statusResponse(fields string) []byte {
	return fixture(soap12, "", `<p:GetStatusResponse><p:PTZStatus>`+fields+`</p:PTZStatus></p:GetStatusResponse>`)
}

func TestGetStatus(t *testing.T) {
	for _, tc := range []struct {
		name, fields string
		want         Position
	}{
		{"all", `<t:Position><t:PanTilt x="-.25" y="+0.0"/><t:Zoom x="9e-1"/></t:Position>`, Position{-.25, 0, .9}},
		{"no position", `<t:UtcTime>2025-01-01T00:00:00Z</t:UtcTime>`, Position{}},
		{"zoom only", `<t:Position><t:Zoom x=".4"/></t:Position>`, Position{Zoom: .4}},
		{"pan tilt only", `<t:Position><t:PanTilt x="-.25" y="1"/></t:Position>`, Position{Pan: -.25, Tilt: 1}},
		{"extension ignored", `<t:Position><t:Zoom x=".4"/><Extra xmlns="urn:ignored"/></t:Position>`, Position{Zoom: .4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseGetStatusResponse(200, statusResponse(tc.fields))
			if err != nil || got != tc.want {
				t.Fatalf("got %+v, %v; want %+v", got, err, tc.want)
			}
		})
	}
}

func TestGetStatusRejectsInvalidCoordinates(t *testing.T) {
	for _, fields := range []string{
		`<t:PanTilt y="0"/>`, `<t:PanTilt x="0"/>`, `<t:Zoom x="0" x="1"/>`,
		`<t:Zoom x="0"/><t:Zoom x="1"/>`, `<p:Zoom x="1"/>`, `<t:Zoom t:x="1"/>`, `<t:Zoom x="1"><t:Nested/></t:Zoom>`,
		`<t:Zoom x="NaN"/>`, `<t:Zoom x="INF"/>`, `<t:Zoom x="-Inf"/>`, `<t:Zoom x="1e9999"/>`,
		`<t:Zoom x="0x1p0"/>`, `<t:Zoom x="1_0"/>`, `<t:Zoom x="SYNTHETIC_PRIVATE_TEXT"/>`,
	} {
		got, err := ParseGetStatusResponse(200, statusResponse(`<t:Position>`+fields+`</t:Position>`))
		if got != (Position{}) || !errors.Is(err, ErrUnavailable) || strings.Contains(fmt.Sprint(err), "SYNTHETIC_PRIVATE_TEXT") {
			t.Errorf("unexpected result for %q: %+v, %v", fields, got, err)
		}
	}
}

func TestGetProfiles(t *testing.T) {
	body := fixture(soap11, "", `<m:GetProfilesResponse>
		<m:Profiles token="first"><t:Name>fixture</t:Name></m:Profiles>
		<m:Profiles token="second&amp;test"><t:PTZConfiguration token="ptz-2"><t:NodeToken>node</t:NodeToken></t:PTZConfiguration></m:Profiles>
	</m:GetProfilesResponse>`)
	want := []Profile{{Token: "first"}, {Token: "second&test", PTZConfigurationToken: "ptz-2"}}
	got, err := ParseGetProfilesResponse(200, body)
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("got %+v, %v; want %+v", got, err, want)
	}
	for _, tc := range []struct {
		profiles string
		want     ErrorCode
	}{
		{"", ErrPTZNotConfigured},
		{`<m:Profiles/>`, ErrUnavailable},
		{`<m:Profiles token="one"><t:PTZConfiguration/></m:Profiles>`, ErrUnavailable},
		{`<m:Profiles token="one"><t:PTZConfiguration token="two"/><t:PTZConfiguration token="three"/></m:Profiles>`, ErrUnavailable},
		{`<t:Profiles token="one"/>`, ErrUnavailable},
	} {
		got, err := ParseGetProfilesResponse(200, fixture(soap12, "", `<m:GetProfilesResponse>`+tc.profiles+`</m:GetProfilesResponse>`))
		if got != nil || !errors.Is(err, tc.want) {
			t.Errorf("unexpected result for %q: %+v, %v; want %s", tc.profiles, got, err, string(tc.want))
		}
	}
}

func TestAbsoluteMoveAck(t *testing.T) {
	for _, tc := range []struct {
		status  int
		payload string
		ok      bool
	}{
		{0, moveAck, true}, {200, moveAck, true}, {201, "", true}, {202, "", true},
		{200, "", false}, {204, "", false}, {500, moveAck, false},
		{200, `<p:AbsoluteMoveResponse>unexpected</p:AbsoluteMoveResponse>`, false},
		{200, `<p:AbsoluteMoveResponse><t:Unexpected/></p:AbsoluteMoveResponse>`, false},
	} {
		var body []byte
		if tc.payload != "" {
			body = fixture(soap12, "", tc.payload)
		}
		err := ParseAbsoluteMoveResponse(tc.status, body)
		if (tc.ok && err != nil) || (!tc.ok && !errors.Is(err, ErrUnavailable)) {
			t.Errorf("status %d payload %q: got %v, want success=%v", tc.status, tc.payload, err, tc.ok)
		}
	}
}

func TestMarshalRequests(t *testing.T) {
	const token = `fixture<&"'>`
	status, err := MarshalGetStatusRequest(token)
	if err != nil {
		t.Fatal(err)
	}
	move, err := MarshalAbsoluteMoveRequest(token, Position{-.25, .6, 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		body               []byte
		space, op, content string
	}{
		{MarshalGetProfilesRequest(), media, "GetProfiles", `<media:GetProfiles/>`},
		{status, ptz, "GetStatus", `<ptz:GetStatus><ptz:ProfileToken>fixture&lt;&amp;&#34;&#39;&gt;</ptz:ProfileToken></ptz:GetStatus>`},
		{move, ptz, "AbsoluteMove", `<ptz:AbsoluteMove><ptz:ProfileToken>fixture&lt;&amp;&#34;&#39;&gt;</ptz:ProfileToken><ptz:Position><tt:PanTilt x="-0.25" y="0.6"/><tt:Zoom x="1"/></ptz:Position></ptz:AbsoluteMove>`},
	} {
		if !strings.Contains(string(tc.body), tc.content) {
			t.Errorf("%s payload mismatch: %s", tc.op, tc.body)
		}
		// Use the envelope validator to ensure the output is valid XML with one
		// correctly namespaced body element and no extra payload from the token.
		if _, err := response(0, tc.body, tc.space, tc.op); err != nil {
			t.Errorf("%s envelope: %v", tc.op, err)
		}
		if strings.Contains(string(tc.body), "Header") {
			t.Errorf("unexpected header for %s", tc.op)
		}
	}
	for _, invalid := range []string{"", "  ", "\x00", "\xff", strings.Repeat("a", 65)} {
		if body, err := MarshalGetStatusRequest(invalid); body != nil || !errors.Is(err, ErrBadRequest) {
			t.Errorf("invalid token %q: got %v, %v", invalid, body, err)
		}
	}
	for _, invalid := range []Position{{Pan: math.NaN()}, {Tilt: math.Inf(-1)}, {Zoom: math.Inf(1)}} {
		if body, err := MarshalAbsoluteMoveRequest(token, invalid); body != nil || !errors.Is(err, ErrBadRequest) {
			t.Errorf("invalid target %+v: got %v, %v", invalid, body, err)
		}
	}
}
