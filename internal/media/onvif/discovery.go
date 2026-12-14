package onvif

import (
	"context"
	"net/url"
	"strconv"
	"strings"
	"unicode"
)

const (
	device                = "http://www.onvif.org/ver10/device/wsdl"
	GetCapabilitiesAction = device + "/GetCapabilities"
	GetStreamURIAction    = media + "/GetStreamUri"
	GetSnapshotURIAction  = media + "/GetSnapshotUri"
	defaultStreamPort     = 554
)

// DiscoverProfile confirms that the device advertises the pinned media service,
// then selects the first profile in wire order, even if only later profiles
// support PTZ (as in Python's _build_context). Never route a request by XAddr.
func (c *Client) DiscoverProfile(ctx context.Context) (Profile, error) {
	const request = envelopeStart + `<d:GetCapabilities xmlns:d="` + device + `"><d:Category>Media</d:Category></d:GetCapabilities>` + envelopeEnd
	status, body, err := c.call(ctx, c.deviceEndpoint, GetCapabilitiesAction, []byte(request))
	if err != nil {
		return Profile{}, err
	}
	addr, err := responseAddress(status, body, device, "GetCapabilitiesResponse", "Capabilities", "Media", "XAddr")
	if err != nil {
		return Profile{}, err
	}
	if addr != c.mediaEndpoint.String() {
		return Profile{}, ErrUnavailable
	}
	profiles, err := c.GetProfiles(ctx)
	if err != nil {
		return Profile{}, err
	}
	return profiles[0], nil // GetProfiles rejects empty responses.
}

// GetStreamURI requests unicast RTP over RTSP. The returned URI may contain
// sensitive query parameters; do not log it. No RTSP connection is made.
func (c *Client) GetStreamURI(ctx context.Context, profileToken string) (string, error) {
	token, err := tokenXML("media", profileToken)
	if err != nil {
		return "", err
	}
	request := envelopeStart + `<media:GetStreamUri><media:StreamSetup><tt:Stream>RTP-Unicast</tt:Stream>` +
		`<tt:Transport><tt:Protocol>RTSP</tt:Protocol></tt:Transport></media:StreamSetup>` + token + `</media:GetStreamUri>` + envelopeEnd
	status, body, err := c.call(ctx, c.mediaEndpoint, GetStreamURIAction, []byte(request))
	if err != nil {
		return "", err
	}
	raw, err := responseAddress(status, body, media, "GetStreamUriResponse", "MediaUri", "Uri")
	if err != nil {
		return "", err
	}
	if !c.validStreamURI(raw) {
		return "", ErrUnavailable
	}
	return raw, nil
}

// GetSnapshotURI requests a snapshot address for the selected profile without
// fetching it. Only query-free HTTP paths on the pinned media origin are allowed.
func (c *Client) GetSnapshotURI(ctx context.Context, profileToken string) (string, error) {
	token, err := tokenXML("media", profileToken)
	if err != nil {
		return "", err
	}
	request := envelopeStart + `<media:GetSnapshotUri>` + token + `</media:GetSnapshotUri>` + envelopeEnd
	status, body, err := c.call(ctx, c.mediaEndpoint, GetSnapshotURIAction, []byte(request))
	if err != nil {
		return "", err
	}
	raw, err := responseAddress(status, body, media, "GetSnapshotUriResponse", "MediaUri", "Uri")
	if err != nil {
		return "", err
	}
	u, ok := fixtureEndpoint(raw)
	if !ok || u == nil || u.Host != c.mediaEndpoint.Host || strings.HasPrefix(u.Path, "//") ||
		strings.Contains(u.Path, `\`) || strings.IndexFunc(u.Path, unicode.IsControl) >= 0 {
		return "", ErrUnavailable
	}
	return raw, nil
}

// Discovery operations return a service-specific wrapper with schema-typed fields.
func responseAddress(status int, body []byte, service, operation, wrapper string, fields ...string) (string, error) {
	payload, err := response(status, body, service, operation)
	if err != nil {
		return "", err
	}
	node, err := payload.child(service, wrapper)
	for _, field := range fields {
		if err != nil || node == nil || node.hasText() {
			return "", errMalformed
		}
		node, err = node.child(types, field)
	}
	if err != nil || node == nil || len(node.children) != 0 || !node.hasText() || len(node.text) > maxEndpointBytes {
		return "", errMalformed
	}
	return string(node.text), nil
}

func (c *Client) validStreamURI(raw string) bool {
	if !strings.HasPrefix(raw, "rtsp://") || strings.ContainsAny(raw, "#\\") || strings.IndexFunc(raw, unicode.IsSpace) >= 0 {
		return false
	}
	u, err := url.Parse(raw)
	if err != nil || u.User != nil || u.Path == "" || u.String() != raw {
		return false
	}
	// Compare the entire authority, including IPv6 brackets and canonical port.
	host := strings.TrimSuffix(c.mediaEndpoint.Host, ":"+c.mediaEndpoint.Port())
	if u.Host != host+":"+strconv.Itoa(int(c.streamPort)) && !(c.streamPort == defaultStreamPort && u.Host == host) {
		return false
	}
	decoded, err := url.PathUnescape(raw)
	return err == nil && !strings.Contains(decoded, `\`) && strings.IndexFunc(decoded, unicode.IsControl) < 0
}
