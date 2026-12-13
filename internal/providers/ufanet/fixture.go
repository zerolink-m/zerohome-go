package ufanet

import (
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
)

var errInvalidFixture = errors.New("ufanet: invalid media fixture")
var errMissingFixture = errors.New("ufanet: media fixture not found")

// FixtureResponse is an in-memory synthetic response. Body contains the
// decoded bytes (including binary media, if needed). A zero status means 200.
// Location can be set for redirect fixtures; it is never interpreted.
type FixtureResponse struct {
	StatusCode  int
	ContentType string
	Location    string
	Body        string
}

// FixtureTransport serves responses from an immutable in-memory table. It
// never performs DNS, HTTP or any other network I/O; misses fail closed.
type FixtureTransport struct {
	responses map[string]FixtureResponse
}

// NewFixtureTransport copies a table keyed by synthetic absolute media URLs.
// Query strings are matched as written, without reordering or stripping tokens.
func NewFixtureTransport(responses map[string]FixtureResponse) (*FixtureTransport, error) {
	t := &FixtureTransport{responses: make(map[string]FixtureResponse, len(responses))}
	for raw, response := range responses {
		u, err := url.Parse(raw)
		if err != nil || !validResourceURL(raw, strings.ToLower(u.Hostname())) {
			return nil, errInvalidFixture
		}
		if response.StatusCode == 0 {
			response.StatusCode = http.StatusOK
		}
		if response.StatusCode < 100 || response.StatusCode > 599 {
			return nil, errInvalidFixture
		}
		key := u.String()
		if _, ok := t.responses[key]; ok {
			return nil, errInvalidFixture
		}
		t.responses[key] = response
	}
	return t, nil
}

// RoundTrip serves a single synthetic GET and ignores redirect targets.
func (t *FixtureTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t == nil || req == nil || req.URL == nil || req.Method != http.MethodGet {
		return nil, errMissingFixture
	}
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	fixture, ok := t.responses[req.URL.String()]
	if !ok {
		return nil, errMissingFixture
	}
	header := make(http.Header)
	if fixture.ContentType != "" {
		header.Set("Content-Type", fixture.ContentType)
	}
	if fixture.Location != "" {
		header.Set("Location", fixture.Location)
	}
	return &http.Response{
		StatusCode: fixture.StatusCode, Header: header,
		Body: io.NopCloser(strings.NewReader(fixture.Body)), ContentLength: int64(len(fixture.Body)),
	}, nil
}
