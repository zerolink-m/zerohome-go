package tuya

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	mathrand "math/rand/v2"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	defaultClientTimeout = 15 * time.Second
	refreshLeeway        = 60 * time.Second
	maxResponseBytes     = 1 << 20
	maxAttempts          = 3
	tokenPath            = "/v1.0/token"
)

var (
	ErrInvalidRequest   = errors.New("tuya: invalid cloud request")
	ErrTransport        = errors.New("tuya: cloud transport failed")
	ErrRedirect         = errors.New("tuya: cloud redirect denied")
	ErrResponseTooLarge = errors.New("tuya: cloud response exceeds size limit")
	ErrInvalidResponse  = errors.New("tuya: invalid cloud response")
)

// StatusError contains only the HTTP status, never the reason phrase or body.
type StatusError struct{ StatusCode int }

func (e *StatusError) Error() string { return fmt.Sprintf("tuya: cloud HTTP status %d", e.StatusCode) }

// APIError exposes the numeric business code for programmatic handling. Its
// error text excludes all provider-controlled fields, including the code.
type APIError struct{ Code int }

func (*APIError) Error() string { return "tuya: cloud API rejected the request" }

// ClientConfig selects one of the pinned Python connection schema's Tuya
// regions or HTTPS origins. Timeout bounds an entire Do, including token
// acquisition, retries, and response reads. Zero selects 15 seconds.
type ClientConfig struct {
	Endpoint, AccessID, AccessSecret, Language string
	Timeout                                    time.Duration
}

// Client is a concurrent-safe signed Tuya Cloud HTTP client. Use NewClient to
// construct it and do not copy it after construction.
type Client struct {
	origin, accessID, secret, language string
	transport                          http.RoundTripper
	timeout                            time.Duration

	tokenGate chan struct{}
	cached    *cloudToken // guarded by tokenGate
}

type cloudToken struct {
	access, refresh string
	expires         time.Time
}

// NewClient verifies the configured origin without DNS or network access.
// A trusted transport is mandatory and remains caller-owned. It must honor
// request contexts and preserve the request origin and TLS verification outside
// synthetic tests. The client never invokes a default transport or follows redirects.
func NewClient(cfg ClientConfig, transport http.RoundTripper) (*Client, error) {
	origin, ok := cloudOrigin(cfg.Endpoint)
	if !ok {
		return nil, errors.New("tuya: unsupported cloud endpoint")
	}
	switch v := reflect.ValueOf(transport); v.Kind() {
	case reflect.Invalid:
		return nil, errors.New("tuya: cloud transport is required")
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.Slice:
		if v.IsNil() {
			return nil, errors.New("tuya: cloud transport is required")
		}
	}
	if cfg.AccessID == "" || !headerValue(cfg.AccessID) || strings.TrimSpace(cfg.AccessID) != cfg.AccessID ||
		cfg.AccessSecret == "" || len(cfg.AccessSecret) > maxFieldBytes || !utf8.ValidString(cfg.AccessSecret) ||
		!headerValue(cfg.Language) || strings.TrimSpace(cfg.Language) != cfg.Language || cfg.Timeout < 0 {
		return nil, errors.New("tuya: invalid cloud client configuration")
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = defaultClientTimeout
	}
	return &Client{
		origin: origin, accessID: cfg.AccessID, secret: cfg.AccessSecret, language: cfg.Language,
		transport: transport, timeout: cfg.Timeout, tokenGate: make(chan struct{}, 1),
	}, nil
}

var cloudRegions = [...]struct{ region, host string }{
	{"cn", "openapi.tuyacn.com"},
	{"us", "openapi.tuyaus.com"},
	{"us-e", "openapi-ueaz.tuyaus.com"},
	{"eu", "openapi.tuyaeu.com"},
	{"eu-w", "openapi-weaz.tuyaeu.com"},
	{"in", "openapi.tuyain.com"},
	{"sg", "openapi-sg.iotbing.com"},
}

// CloudHosts returns a copy of the exact HTTPS host allowlist for transport wiring.
func CloudHosts() []string {
	hosts := make([]string, 0, len(cloudRegions))
	for _, r := range cloudRegions {
		hosts = append(hosts, r.host)
	}
	return hosts
}

func cloudOrigin(endpoint string) (string, bool) {
	host := strings.TrimSuffix(strings.TrimPrefix(endpoint, "https://"), "/")
	for _, r := range cloudRegions {
		if endpoint == r.region || host == r.host {
			return "https://" + r.host, true
		}
	}
	return "", false
}

// Do sends a signed, authenticated request and returns the raw JSON result.
// An absent result is nil; an explicit JSON null is returned as "null". Query
// and body use the types supported by SignRequest and must not be mutated
// until Do returns. Token endpoints are managed internally.
func (c *Client) Do(ctx context.Context, method, path string, query map[string]any, body any) (json.RawMessage, error) {
	method = strings.ToUpper(method)
	switch method {
	case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch:
	default:
		return nil, ErrInvalidRequest
	}
	decoded, err := url.PathUnescape(path)
	if err != nil || !validPath(path) || strings.HasPrefix(decoded, "//") || strings.Contains(decoded, "\\") {
		return nil, ErrInvalidRequest
	}
	for _, part := range strings.Split(decoded, "/") {
		if part == "." || part == ".." {
			return nil, ErrInvalidRequest
		}
	}
	if decoded == tokenPath || strings.HasPrefix(decoded, tokenPath+"/") {
		return nil, ErrInvalidRequest
	}
	if _, _, err := CanonicalizeQuery(query); err != nil {
		return nil, ErrInvalidRequest
	}
	payload, err := SerializeBody(body)
	if err != nil {
		return nil, ErrInvalidRequest
	}

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	return c.request(ctx, Request{Method: method, Path: path, Query: query, Body: payload}, true)
}

func (c *Client) lockToken(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case c.tokenGate <- struct{}{}:
		return nil
	}
}

func (c *Client) tokenFor(ctx context.Context) (*cloudToken, error) {
	if err := c.lockToken(ctx); err != nil {
		return nil, err
	}
	defer func() { <-c.tokenGate }()
	if c.cached != nil && time.Now().Add(refreshLeeway).Before(c.cached.expires) {
		return c.cached, nil
	}
	if c.cached != nil && c.cached.refresh != "" {
		refreshed, err := c.fetchToken(ctx, c.cached.refresh)
		if err == nil {
			c.cached = refreshed
			return refreshed, nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if err == ErrRedirect {
			return nil, err
		}
	}
	c.cached = nil
	fresh, err := c.fetchToken(ctx, "")
	if err == nil {
		c.cached = fresh
	}
	return fresh, err
}

func (c *Client) invalidateToken(ctx context.Context, used *cloudToken) error {
	if err := c.lockToken(ctx); err != nil {
		return err
	}
	defer func() { <-c.tokenGate }()
	if c.cached == used {
		c.cached = nil
	}
	return nil
}

func (c *Client) fetchToken(ctx context.Context, refresh string) (*cloudToken, error) {
	input := Request{Method: http.MethodGet, Path: tokenPath, TokenEndpoint: true}
	if refresh == "" {
		input.Query = map[string]any{"grant_type": 1}
	} else {
		input.Path += "/" + url.PathEscape(refresh)
	}
	result, err := c.request(ctx, input, true)
	if err != nil {
		return nil, err
	}
	var data struct {
		Access  string      `json:"access_token"`
		Refresh string      `json:"refresh_token"`
		Expires json.Number `json:"expire_time"`
	}
	if json.Unmarshal(result, &data) != nil || data.Access == "" || !headerValue(data.Access) ||
		strings.TrimSpace(data.Access) != data.Access || !headerValue(data.Refresh) ||
		strings.TrimSpace(data.Refresh) != data.Refresh || data.Refresh == "." || data.Refresh == ".." ||
		strings.ContainsAny(data.Refresh, "/\\") {
		return nil, ErrInvalidResponse
	}
	seconds := 7200.0
	if data.Expires != "" {
		seconds, err = data.Expires.Float64()
	}
	if err != nil || math.IsNaN(seconds) || seconds < 0 || seconds >= float64(math.MaxInt64)/float64(time.Second) {
		return nil, ErrInvalidResponse
	}
	return &cloudToken{access: data.Access, refresh: data.Refresh, expires: time.Now().Add(time.Duration(seconds * float64(time.Second)))}, nil
}

func (c *Client) request(ctx context.Context, input Request, allowRetry bool) (json.RawMessage, error) {
	input.AccessID, input.AccessSecret, input.Language = c.accessID, c.secret, c.language
	replaced := false
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var used *cloudToken
		if !input.TokenEndpoint {
			var err error
			used, err = c.tokenFor(ctx)
			if err != nil {
				return nil, err
			}
			input.AccessToken = used.access
		}
		input.TimestampMS = strconv.FormatInt(time.Now().UnixMilli(), 10)
		// Use UUIDv4 hex (no separators), as the pinned Python client does.
		var nonce [16]byte
		_, _ = rand.Read(nonce[:]) // Go guarantees success or process termination.
		nonce[6], nonce[8] = nonce[6]&0x0f|0x40, nonce[8]&0x3f|0x80
		input.Nonce = fmt.Sprintf("%x", nonce)
		signed, err := SignRequest(input)
		if err != nil {
			return nil, ErrInvalidRequest
		}
		result, err := c.exchange(ctx, signed)
		if err == nil {
			return result, nil
		}
		// Retry explicitly rejected requests for pinned business codes. Don't
		// replay mutations after an ambiguous transport failure.
		retry := err == ErrTransport && input.Method == http.MethodGet
		if api, ok := err.(*APIError); ok {
			switch api.Code {
			case 1010, 1011, 1400:
				if used != nil {
					if invalidateErr := c.invalidateToken(ctx, used); invalidateErr != nil {
						return nil, invalidateErr
					}
					if allowRetry && !replaced {
						replaced = true
						continue
					}
				}
			case 1110, 1111, 1199:
				retry = true
			}
		}
		if !allowRetry || !retry || attempt >= maxAttempts {
			return nil, err
		}
		delay := (500 * time.Millisecond) << (attempt - 1)
		timer := time.NewTimer(delay + mathrand.N(delay/2))
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func (c *Client) exchange(ctx context.Context, signed SignedRequest) (json.RawMessage, error) {
	req, err := http.NewRequestWithContext(ctx, signed.Method, c.origin+signed.Target, bytes.NewReader(signed.Body))
	if err != nil || req.URL.RequestURI() != signed.Target {
		return nil, ErrInvalidRequest
	}
	for name, value := range signed.Headers {
		req.Header.Set(name, value)
	}
	// RoundTrip executes exactly one exchange; it never interprets Location.
	resp, err := c.transport.RoundTrip(req)
	if resp != nil && resp.Body != nil {
		defer resp.Body.Close()
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil || resp == nil {
		return nil, ErrTransport
	}
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return nil, ErrRedirect
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &StatusError{StatusCode: resp.StatusCode}
	}
	if resp.Body == nil {
		return nil, ErrInvalidResponse
	}
	if resp.ContentLength > maxResponseBytes {
		return nil, ErrResponseTooLarge
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if len(data) > maxResponseBytes {
		return nil, ErrResponseTooLarge
	}
	if err != nil {
		return nil, ErrTransport
	}
	var envelope struct {
		Success *bool           `json:"success"`
		Code    json.RawMessage `json:"code"`
		Result  json.RawMessage `json:"result"`
	}
	if json.Unmarshal(data, &envelope) != nil || envelope.Success == nil {
		return nil, ErrInvalidResponse
	}
	if !*envelope.Success {
		var number json.Number
		_ = json.Unmarshal(envelope.Code, &number)
		code, _ := strconv.Atoi(string(number))
		return nil, &APIError{Code: code}
	}
	return envelope.Result, nil
}
