package onvif

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha1" // Required by the WS-Security UsernameToken PasswordDigest profile.
	"encoding/base64"
	"encoding/xml"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	defaultClientTimeout = 10 * time.Second // Pinned Python ONVIF_TIMEOUT_SECONDS default.
	maxClientTimeout     = 30 * time.Second
	maxEndpointBytes     = 2048
	maxCredentialBytes   = 1024
	maxRequestBytes      = 8 << 10

	wsseNamespace = "http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-secext-1.0.xsd"
	wsuNamespace  = "http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-utility-1.0.xsd"
	digestType    = "http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-username-token-profile-1.0#PasswordDigest"
	nonceEncoding = "http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-soap-message-security-1.0#Base64Binary"
)

// ClientConfig pins the full service URLs for disposable HTTP fixtures. Each
// must use a literal loopback IP and an explicit path, with no userinfo, query,
// or fragment. An empty endpoint disables that service. An empty username and
// password omit WS-Security. Timeout defaults to 10 seconds and is capped at 30.
type ClientConfig struct {
	// DeviceEndpoint enables media discovery only with a pinned MediaEndpoint.
	DeviceEndpoint string
	// StreamPort pins the RTSP port on the media host (zero means 554).
	StreamPort    uint16
	MediaEndpoint string
	PTZEndpoint   string
	Username      string
	Password      string
	Timeout       time.Duration
}

// Client sends SOAP operations only to its configured endpoints.
// A Client constructed by NewClient is safe for concurrent calls.
type Client struct {
	deviceEndpoint *url.URL
	streamPort     uint16
	mediaEndpoint  *url.URL
	ptzEndpoint    *url.URL
	username       string
	password       string
	timeout        time.Duration
	transport      http.RoundTripper
}

// String and GoString keep credentials and endpoints out of formatted logs.
func (Client) String() string   { return "onvif.Client" }
func (Client) GoString() string { return "onvif.Client" }

// NewClient validates the configuration without performing any I/O. The
// mandatory caller-owned transport must be trusted, honor request contexts
// (including while reading bodies), and send requests directly without rewriting
// URLs, proxying, following redirects, or replaying operations. A standard
// *http.Transport must have Proxy == nil. Do not mutate it after injection.
func NewClient(cfg ClientConfig, transport http.RoundTripper) (*Client, error) {
	switch v := reflect.ValueOf(transport); v.Kind() {
	case reflect.Invalid:
		return nil, ErrBadRequest
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.Slice:
		if v.IsNil() {
			return nil, ErrBadRequest
		}
	}
	if t, ok := transport.(*http.Transport); ok && t.Proxy != nil {
		return nil, ErrBadRequest
	}

	mediaURL, mediaOK := fixtureEndpoint(cfg.MediaEndpoint)
	ptzURL, ptzOK := fixtureEndpoint(cfg.PTZEndpoint)
	deviceURL, deviceOK := fixtureEndpoint(cfg.DeviceEndpoint)
	if !mediaOK || !ptzOK || !deviceOK || (mediaURL == nil && ptzURL == nil) ||
		(deviceURL != nil && (mediaURL == nil || deviceURL.Hostname() != mediaURL.Hostname())) ||
		(cfg.StreamPort != 0 && mediaURL == nil) ||
		cfg.Timeout < 0 || cfg.Timeout > maxClientTimeout ||
		!validUsername(cfg.Username) || len(cfg.Password) > maxCredentialBytes ||
		!utf8.ValidString(cfg.Password) || (cfg.Username == "" && cfg.Password != "") {
		return nil, ErrBadRequest
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = defaultClientTimeout
	}
	if cfg.StreamPort == 0 {
		cfg.StreamPort = defaultStreamPort
	}
	return &Client{
		deviceEndpoint: deviceURL,
		streamPort:     cfg.StreamPort,
		mediaEndpoint:  mediaURL,
		ptzEndpoint:    ptzURL,
		username:       cfg.Username,
		password:       cfg.Password,
		timeout:        cfg.Timeout,
		transport:      transport,
	}, nil
}

func fixtureEndpoint(raw string) (*url.URL, bool) {
	if raw == "" {
		return nil, true
	}
	if len(raw) > maxEndpointBytes || !strings.HasPrefix(raw, "http://") || strings.ContainsAny(raw, "?#") {
		return nil, false
	}
	u, err := url.Parse(raw)
	if err != nil || u.Opaque != "" || u.User != nil || u.Path == "" || u.String() != raw || strings.HasSuffix(u.Host, ":") {
		return nil, false
	}
	ip, err := netip.ParseAddr(u.Hostname())
	if err != nil || !ip.IsLoopback() || ip.Zone() != "" || ip.Is6() != strings.HasPrefix(u.Host, "[") {
		return nil, false
	}
	if p := u.Port(); p != "" {
		port, err := strconv.ParseUint(p, 10, 16)
		if err != nil || port == 0 {
			return nil, false
		}
	}
	return u, true
}

func validUsername(s string) bool {
	if len(s) > maxCredentialBytes || !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if (r < 0x20 && r != '\t' && r != '\n' && r != '\r') || r == 0xfffe || r == 0xffff {
			return false
		}
	}
	return true
}

// GetProfiles retrieves media profiles in wire order.
func (c *Client) GetProfiles(ctx context.Context) ([]Profile, error) {
	status, body, err := c.call(ctx, c.mediaEndpoint, GetProfilesAction, MarshalGetProfilesRequest())
	if err != nil {
		return nil, err
	}
	return ParseGetProfilesResponse(status, body)
}

// GetStatus retrieves the absolute position for the supplied profile token.
func (c *Client) GetStatus(ctx context.Context, profileToken string) (Position, error) {
	request, err := MarshalGetStatusRequest(profileToken)
	if err != nil {
		return Position{}, err
	}
	status, body, err := c.call(ctx, c.ptzEndpoint, GetStatusAction, request)
	if err != nil {
		return Position{}, err
	}
	return ParseGetStatusResponse(status, body)
}

// AbsoluteMove sends a fully resolved position; the caller checks PTZ ranges.
func (c *Client) AbsoluteMove(ctx context.Context, profileToken string, target Position) error {
	request, err := MarshalAbsoluteMoveRequest(profileToken, target)
	if err != nil {
		return err
	}
	status, body, err := c.call(ctx, c.ptzEndpoint, AbsoluteMoveAction, request)
	if err != nil {
		return err
	}
	return ParseAbsoluteMoveResponse(status, body)
}

func (c *Client) call(ctx context.Context, endpoint *url.URL, action string, body []byte) (int, []byte, error) {
	if ctx == nil || endpoint == nil {
		return 0, nil, ErrBadRequest
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	if err := requestContextError(ctx); err != nil {
		return 0, nil, err
	}
	if c.username != "" {
		var nonce [16]byte
		rand.Read(nonce[:])
		var err error
		body, err = withUsernameToken(body, c.username, c.password, nonce, time.Now())
		if err != nil {
			return 0, nil, err
		}
	}
	if len(body) > maxRequestBytes {
		return 0, nil, ErrBadRequest
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), bytes.NewReader(body))
	if err != nil {
		return 0, nil, ErrBadRequest
	}
	req.GetBody = nil // Do not offer a replayable POST to the transport.
	req.Header.Set("Content-Type", `application/soap+xml; charset=utf-8; action="`+action+`"`)
	req.Header.Set("SOAPAction", `"`+action+`"`)
	if err := requestContextError(ctx); err != nil {
		return 0, nil, err
	}

	// RoundTrip, not http.Client.Do: no default transport, redirect handling,
	// cookie jar, or HTTP authentication challenge/retry.
	resp, err := c.transport.RoundTrip(req)
	if resp != nil && resp.Body != nil {
		defer resp.Body.Close()
	}
	if ctxErr := requestContextError(ctx); ctxErr != nil {
		return 0, nil, ctxErr
	}
	if err != nil || resp == nil {
		return 0, nil, ErrUnavailable
	}
	status := resp.StatusCode
	switch {
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return 0, nil, ErrAuthRejected
	case status < 200 || status > 599 || status/100 == 3 || resp.Body == nil:
		return 0, nil, ErrUnavailable
	case resp.ContentLength > MaxResponseBytes:
		return 0, nil, errLimit
	}
	result, err := io.ReadAll(io.LimitReader(resp.Body, MaxResponseBytes+1))
	if ctxErr := requestContextError(ctx); ctxErr != nil {
		return 0, nil, ctxErr
	}
	if err != nil {
		return 0, nil, ErrUnavailable
	}
	if len(result) > MaxResponseBytes {
		return 0, nil, errLimit
	}
	return status, result, nil
}

func requestContextError(ctx context.Context) error {
	switch ctx.Err() {
	case context.DeadlineExceeded:
		return ErrTimeout
	case context.Canceled:
		return context.Canceled // Never return a caller-supplied cancellation cause.
	default:
		return nil
	}
}

// withUsernameToken inserts a header into the envelope produced by the codec.
// The pinned Python ONVIF/Zeep stack uses a fresh 16-byte nonce, UTC seconds,
// and Base64(SHA-1(raw nonce || Created || UTF-8 password)).
func withUsernameToken(body []byte, username, password string, nonce [16]byte, now time.Time) ([]byte, error) {
	created := now.UTC().Format(time.RFC3339)
	digest := sha1.New()
	if _, err := digest.Write(nonce[:]); err != nil {
		return nil, ErrUnavailable // E.g. SHA-1 is disabled by the runtime crypto policy.
	}
	digest.Write([]byte(created))
	digest.Write([]byte(password))

	var header bytes.Buffer
	header.WriteString(`<s:Header><wsse:Security xmlns:wsse="` + wsseNamespace + `" xmlns:wsu="` + wsuNamespace + `"><wsse:UsernameToken><wsse:Username>`)
	xml.EscapeText(&header, []byte(username)) // bytes.Buffer writes cannot fail.
	header.WriteString(`</wsse:Username><wsse:Password Type="` + digestType + `">`)
	header.WriteString(base64.StdEncoding.EncodeToString(digest.Sum(nil)))
	header.WriteString(`</wsse:Password><wsse:Nonce EncodingType="` + nonceEncoding + `">`)
	header.WriteString(base64.StdEncoding.EncodeToString(nonce[:]))
	header.WriteString(`</wsse:Nonce><wsu:Created>` + created + `</wsu:Created></wsse:UsernameToken></wsse:Security></s:Header>`)
	const bodyStart = "<s:Body>"
	return bytes.Replace(body, []byte(bodyStart), append(header.Bytes(), bodyStart...), 1), nil
}
