package ufanet

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"
)

// Limits from the pinned Python media service and HLS resource routes.
const (
	mediaTimeout     = 20 * time.Second
	maxPlaylistBytes = 1 << 20
	maxSnapshotBytes = 8 << 20
	maxResourceBytes = 32 << 20
)

// Media errors never include URLs, tokens, response data or transport errors.
var (
	ErrInvalidMediaConfig = errors.New("ufanet: fixture transport and valid media host required")
	ErrInvalidMediaURL    = errors.New("ufanet: invalid media URL")
	ErrMediaTransport     = errors.New("ufanet: media transport failed")
	ErrMediaRedirect      = errors.New("ufanet: media redirect denied")
	ErrMediaStatus        = errors.New("ufanet: media unavailable")
	ErrMediaTooLarge      = errors.New("ufanet: media response exceeds size limit")
	ErrInvalidMedia       = errors.New("ufanet: invalid media response")
)

// Client fetches synthetic media for a single exact .ufanet.ru host. It is safe
// for concurrent use. Construct it with NewFixtureClient; it cannot dial a host.
// Successful media and content types are fixture data, not safe log values.
type Client struct {
	host      string
	transport http.RoundTripper
}

// NewFixtureClient binds the client to a lowercase ASCII .ufanet.ru hostname
// and an explicit, in-process fixture transport. There is no network fallback.
func NewFixtureClient(host string, transport *FixtureTransport) (*Client, error) {
	if !validHost(host) || transport == nil || transport.responses == nil {
		return nil, ErrInvalidMediaConfig
	}
	return &Client{host: host, transport: transport}, nil
}

// FetchResource authenticates a live or archive descriptor for the expected
// camera, scope and clock before fetching. Its host must also match the client.
// The result is a bounded body and the fixture Content-Type (empty if absent).
func (c *Client) FetchResource(ctx context.Context, codec *Codec, token string, cameraID int64, scope string, now time.Time) ([]byte, string, error) {
	mediaURL, host, err := codec.OpenResource(token, cameraID, scope, now)
	if err != nil {
		return nil, "", err
	}
	if c == nil || c.transport == nil {
		return nil, "", ErrInvalidMediaConfig
	}
	if host != c.host {
		return nil, "", ErrInvalidResource
	}
	return c.fetch(ctx, mediaURL, maxResourceBytes)
}

// FetchPlaylist reads a synthetic live or archive playlist URL. Like Python,
// it strips an optional UTF-8 BOM and requires a UTF-8 body starting #EXTM3U.
// It does not interpret or rewrite HLS entries.
func (c *Client) FetchPlaylist(ctx context.Context, mediaURL string) (string, error) {
	data, _, err := c.fetch(ctx, mediaURL, maxPlaylistBytes)
	if err != nil {
		return "", err
	}
	data = bytes.TrimPrefix(data, []byte("\xef\xbb\xbf"))
	if !utf8.Valid(data) || !bytes.HasPrefix(data, []byte("#EXTM3U")) {
		return "", ErrInvalidMedia
	}
	return string(data), nil
}

// FetchSnapshot reads a synthetic screenshot URL. Like Python, it requires
// an image/jpeg Content-Type prefix and JPEG start-of-image bytes.
func (c *Client) FetchSnapshot(ctx context.Context, mediaURL string) ([]byte, error) {
	data, contentType, err := c.fetch(ctx, mediaURL, maxSnapshotBytes)
	if err != nil {
		return nil, err
	}
	if !strings.HasPrefix(strings.ToLower(contentType), "image/jpeg") || !bytes.HasPrefix(data, []byte{0xff, 0xd8}) {
		return nil, ErrInvalidMedia
	}
	return data, nil
}

func (c *Client) fetch(ctx context.Context, mediaURL string, limit int64) ([]byte, string, error) {
	if c == nil || c.transport == nil || ctx == nil {
		return nil, "", ErrInvalidMediaConfig
	}
	if !validResourceURL(mediaURL, c.host) {
		return nil, "", ErrInvalidMediaURL
	}
	ctx, cancel := context.WithTimeout(ctx, mediaTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, mediaURL, nil)
	if err != nil {
		return nil, "", ErrInvalidMediaURL
	}

	// A single in-process exchange. Never interpret Location, even on the
	// same host. The fixture body is already in its decoded form.
	resp, err := c.transport.RoundTrip(req)
	if resp != nil && resp.Body != nil {
		defer resp.Body.Close()
	}
	if ctx.Err() != nil {
		return nil, "", ctx.Err()
	}
	if err != nil || resp == nil {
		return nil, "", ErrMediaTransport
	}
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return nil, "", ErrMediaRedirect
	}
	if resp.StatusCode != http.StatusOK {
		return nil, "", ErrMediaStatus
	}
	if resp.Body == nil {
		return nil, "", ErrInvalidMedia
	}
	if resp.ContentLength > limit {
		return nil, "", ErrMediaTooLarge
	}
	data, err := io.ReadAll(io.LimitReader(mediaReader{ctx, resp.Body}, limit+1))
	if ctx.Err() != nil {
		return nil, "", ctx.Err()
	}
	if int64(len(data)) > limit {
		return nil, "", ErrMediaTooLarge
	}
	if err != nil {
		return nil, "", ErrMediaTransport
	}
	return data, resp.Header.Get("Content-Type"), nil
}

// Check the total deadline between reads, including reads of fixture bytes.
type mediaReader struct {
	ctx context.Context
	io.Reader
}

func (r mediaReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}
