// Package onvif encodes and decodes local ONVIF SOAP messages for the
// GetStatus, GetProfiles, and AbsoluteMove slice of app/services/onvif_client.py
// at Python revision 2d9667fa5862e34a8cf7240a017bc40a61cc5a61.
// It does not discover devices, authenticate, or perform I/O with cameras.
package onvif

import (
	"encoding/xml"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	ptz   = "http://www.onvif.org/ver20/ptz/wsdl"
	media = "http://www.onvif.org/ver10/media/wsdl"
	types = "http://www.onvif.org/ver10/schema"

	GetStatusAction    = ptz + "/GetStatus"
	GetProfilesAction  = media + "/GetProfiles"
	AbsoluteMoveAction = ptz + "/AbsoluteMove"
)

// Position is the camera's absolute PTZ position in its configured spaces.
type Position struct {
	Pan  float64 `json:"pan"`
	Tilt float64 `json:"tilt"`
	Zoom float64 `json:"zoom"`
}

// Profile contains the references needed by the pinned client. An empty
// PTZConfigurationToken indicates that the profile has no PTZ configuration.
type Profile struct {
	Token                 string
	PTZConfigurationToken string
}

// ParseGetStatusResponse decodes the position. As in Python, absent Position,
// PanTilt, or Zoom elements default the corresponding coordinates to zero.
// For all response parsers, statusCode is the final HTTP status, or zero when
// only an XML fixture is available.
func ParseGetStatusResponse(statusCode int, body []byte) (Position, error) {
	payload, err := response(statusCode, body, ptz, "GetStatusResponse")
	if err != nil {
		return Position{}, err
	}
	status, err := payload.child(ptz, "PTZStatus")
	if err != nil || status == nil || status.hasText() {
		return Position{}, errMalformed
	}
	pos, err := status.child(types, "Position")
	if err != nil || pos == nil {
		return Position{}, err
	}
	if pos.hasText() {
		return Position{}, errMalformed
	}
	panTilt, err := pos.child(types, "PanTilt")
	if err != nil {
		return Position{}, err
	}
	zoom, err := pos.child(types, "Zoom")
	if err != nil {
		return Position{}, err
	}
	var p Position
	if panTilt != nil {
		pan, validPan := coordinate(panTilt, "x")
		tilt, validTilt := coordinate(panTilt, "y")
		if !validPan || !validTilt {
			return Position{}, errMalformed
		}
		p.Pan, p.Tilt = pan, tilt
	}
	if zoom != nil {
		value, valid := coordinate(zoom, "x")
		if !valid {
			return Position{}, errMalformed
		}
		p.Zoom = value
	}
	return p, nil
}

func coordinate(e *element, attr string) (float64, bool) {
	s, ok := e.attr(attr)
	if !ok || len(e.children) != 0 || e.hasText() {
		return 0, false
	}
	s = strings.Trim(s, " \t\r\n")
	// ParseFloat also accepts Go hexadecimal floats and digit separators.
	if strings.ContainsAny(s, "xX_") {
		return 0, false
	}
	value, err := strconv.ParseFloat(s, 64)
	return value, err == nil && finite(value)
}

// ParseGetProfilesResponse returns the profiles in wire order. Python uses
// the first profile even if a later profile has PTZ. An empty list maps to
// ErrPTZNotConfigured, but a profile without a PTZ configuration is valid.
func ParseGetProfilesResponse(statusCode int, body []byte) ([]Profile, error) {
	payload, err := response(statusCode, body, media, "GetProfilesResponse")
	if err != nil {
		return nil, err
	}
	var profiles []Profile
	for _, child := range payload.children {
		if !child.is(media, "Profiles") {
			return nil, errMalformed
		}
		token, _ := child.attr("token")
		if !validToken(token) || child.hasText() {
			return nil, errMalformed
		}
		p := Profile{Token: token}
		config, err := child.child(types, "PTZConfiguration")
		if err != nil {
			return nil, err
		}
		if config != nil {
			p.PTZConfigurationToken, _ = config.attr("token")
			if !validToken(p.PTZConfigurationToken) || config.hasText() {
				return nil, errMalformed
			}
		}
		profiles = append(profiles, p)
	}
	if len(profiles) == 0 {
		return nil, ErrPTZNotConfigured
	}
	return profiles, nil
}

// ParseAbsoluteMoveResponse accepts an empty operation acknowledgment. Like
// the pinned SOAP binding, it also accepts an empty HTTP 201 or 202 response.
func ParseAbsoluteMoveResponse(statusCode int, body []byte) error {
	if len(body) == 0 && (statusCode == 201 || statusCode == 202) {
		return nil
	}
	payload, err := response(statusCode, body, ptz, "AbsoluteMoveResponse")
	if err != nil {
		return err
	}
	if len(payload.children) != 0 {
		return errMalformed
	}
	return nil
}

const envelopeStart = `<s:Envelope xmlns:s="` + soap12 + `" xmlns:ptz="` + ptz + `" xmlns:media="` + media + `" xmlns:tt="` + types + `"><s:Body>`
const envelopeEnd = `</s:Body></s:Envelope>`

// MarshalGetProfilesRequest builds a SOAP 1.2 envelope with no security header.
func MarshalGetProfilesRequest() []byte {
	return []byte(envelopeStart + `<media:GetProfiles/>` + envelopeEnd)
}

// MarshalGetStatusRequest builds a SOAP 1.2 envelope with no security header.
func MarshalGetStatusRequest(profileToken string) ([]byte, error) {
	token, err := tokenXML(profileToken)
	if err != nil {
		return nil, err
	}
	return []byte(envelopeStart + `<ptz:GetStatus>` + token + `</ptz:GetStatus>` + envelopeEnd), nil
}

// MarshalAbsoluteMoveRequest builds a SOAP 1.2 envelope with no security header.
// The caller supplies the fully resolved target, already checked against the
// camera's configured ranges; this codec rejects only invalid wire values.
func MarshalAbsoluteMoveRequest(profileToken string, target Position) ([]byte, error) {
	token, err := tokenXML(profileToken)
	if err != nil || !finite(target.Pan) || !finite(target.Tilt) || !finite(target.Zoom) {
		return nil, ErrBadRequest
	}
	number := func(v float64) string { return strconv.FormatFloat(v, 'g', -1, 64) }
	return []byte(envelopeStart + `<ptz:AbsoluteMove>` + token +
		`<ptz:Position><tt:PanTilt x="` + number(target.Pan) + `" y="` + number(target.Tilt) +
		`"/><tt:Zoom x="` + number(target.Zoom) + `"/></ptz:Position></ptz:AbsoluteMove>` + envelopeEnd), nil
}

func finite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }

func validToken(s string) bool {
	if strings.Trim(s, " \t\r\n") == "" || utf8.RuneCountInString(s) > 64 || !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if (r < 0x20 && r != '\t' && r != '\r' && r != '\n') || r == 0xfffe || r == 0xffff {
			return false
		}
	}
	return true
}

func tokenXML(s string) (string, error) {
	if !validToken(s) {
		return "", ErrBadRequest
	}
	var b strings.Builder
	b.WriteString(`<ptz:ProfileToken>`)
	if err := xml.EscapeText(&b, []byte(s)); err != nil {
		return "", ErrBadRequest
	}
	b.WriteString(`</ptz:ProfileToken>`)
	return b.String(), nil
}
