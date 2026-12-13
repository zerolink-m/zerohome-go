package onvif

import (
	"context"
	"encoding/base64"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const (
	fixtureUsername = "fixture<&é"
	fixturePassword = "synthetic-密<&"
	fixtureMedia    = "http://127.0.0.1:22873/fixture/media"
)

type fixtureRoundTripper func(*http.Request) (*http.Response, error)

func (f fixtureRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestClientPinnedPythonUsernameToken(t *testing.T) {
	// Generated offline with onvif-zeep-async 4.3.0's UsernameDigestTokenDtDiff
	// and Zeep 4.3.3, the versions in the pinned app's requirements.txt. Patch
	// zeep.wsse.username.os.urandom to return bytes(range(16)); set use_digest
	// and created to 2025-01-02T03:04:05.006000Z. No Python needed at test time.
	nonce := [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	now := time.Date(2025, 1, 2, 5, 4, 5, 6_000_000, time.FixedZone("+02:00", 7200))
	body, err := withUsernameToken(MarshalGetProfilesRequest(), fixtureUsername, fixturePassword, nonce, now)
	if err != nil {
		t.Fatal(err)
	}
	fields := inspectUsernameToken(t, body)
	if fields != ([4]string{fixtureUsername, "d4TUPjqYcVsvbY2qSGRecAOL9z8=", "AAECAwQFBgcICQoLDA0ODw==", "2025-01-02T03:04:05Z"}) {
		t.Fatal("UsernameToken differs from pinned Python vector")
	}
}

func inspectUsernameToken(t *testing.T, body []byte) [4]string {
	t.Helper()
	root, err := document(body)
	if err != nil || !root.is(soap12, "Envelope") || len(root.children) != 2 || !root.children[0].is(soap12, "Header") || !root.children[1].is(soap12, "Body") {
		t.Error("invalid secured SOAP envelope")
		return [4]string{}
	}
	onlyChild := func(e *element, ns, name string) *element {
		if e == nil || len(e.children) != 1 || !e.children[0].is(ns, name) {
			return nil
		}
		return e.children[0]
	}
	token := onlyChild(onlyChild(root.children[0], wsseNamespace, "Security"), wsseNamespace, "UsernameToken")
	if token == nil || len(token.children) != 4 {
		t.Error("missing or malformed UsernameToken")
		return [4]string{}
	}
	names := [4]string{"Username", "Password", "Nonce", "Created"}
	spaces := [4]string{wsseNamespace, wsseNamespace, wsseNamespace, wsuNamespace}
	var values [4]string
	for i, child := range token.children {
		if !child.is(spaces[i], names[i]) || len(child.children) != 0 {
			t.Error("unexpected UsernameToken child")
		}
		values[i] = string(child.text)
	}
	if v, _ := token.children[1].attr("Type"); v != digestType {
		t.Error("missing PasswordDigest type")
	}
	if v, _ := token.children[2].attr("EncodingType"); v != nonceEncoding {
		t.Error("missing Base64Binary type")
	}
	return values
}

func TestClientFixtureOperations(t *testing.T) {
	type capture struct {
		action string
		body   []byte
	}
	requests := make(chan capture, 3)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		action := strings.Trim(r.Header.Get("SOAPAction"), `"`)
		if r.Method != http.MethodPost || r.Header.Get("SOAPAction") != `"`+action+`"` ||
			r.Header.Get("Content-Type") != `application/soap+xml; charset=utf-8; action="`+action+`"` ||
			r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
			t.Error("unexpected fixture request headers or method")
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBytes+1))
		if err != nil || len(body) > maxRequestBytes || int64(len(body)) != r.ContentLength || strings.Contains(string(body), fixturePassword) {
			t.Error("invalid fixture request body or length")
		}
		select {
		case requests <- capture{action, body}:
		default:
			t.Error("unexpected extra request")
		}
		if action == GetProfilesAction && r.RequestURI != "/fixture/%6dedia" || action != GetProfilesAction && r.RequestURI != "/fixture/ptz" {
			t.Error("operation did not use its exact configured endpoint")
		}
		w.Header().Set("Set-Cookie", "fixture=must-not-be-replayed")
		w.Header().Set("Location", "/not-the-pinned-service") // Not followed even if present on success.
		switch action {
		case GetProfilesAction:
			io.WriteString(w, envelopeStart+`<media:GetProfilesResponse><media:Profiles token="token&amp;&lt;"><tt:PTZConfiguration token="ptz-config"/></media:Profiles></media:GetProfilesResponse>`+envelopeEnd)
		case GetStatusAction:
			io.WriteString(w, envelopeStart+`<ptz:GetStatusResponse><ptz:PTZStatus><tt:Position><tt:PanTilt x="0.25" y="-0.5"/><tt:Zoom x="0.75"/></tt:Position></ptz:PTZStatus></ptz:GetStatusResponse>`+envelopeEnd)
		case AbsoluteMoveAction:
			w.WriteHeader(http.StatusAccepted)
		default:
			t.Error("unexpected SOAP action")
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer s.Close()
	transport := &http.Transport{}
	defer transport.CloseIdleConnections()
	c, err := NewClient(ClientConfig{MediaEndpoint: s.URL + "/fixture/%6dedia", PTZEndpoint: s.URL + "/fixture/ptz", Username: fixtureUsername, Password: fixturePassword}, transport)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	profiles, err := c.GetProfiles(ctx)
	if err != nil || len(profiles) != 1 || profiles[0] != (Profile{"token&<", "ptz-config"}) {
		t.Fatalf("GetProfiles did not decode fixture: %v", err)
	}
	position, err := c.GetStatus(ctx, profiles[0].Token)
	if err != nil || position != (Position{0.25, -0.5, 0.75}) {
		t.Fatalf("GetStatus did not decode fixture: %v", err)
	}
	target := Position{-0.5, 0.25, 1}
	if err := c.AbsoluteMove(ctx, profiles[0].Token, target); err != nil {
		t.Fatal(err)
	}
	statusWire, _ := MarshalGetStatusRequest(profiles[0].Token)
	moveWire, _ := MarshalAbsoluteMoveRequest(profiles[0].Token, target)
	want := []capture{{GetProfilesAction, MarshalGetProfilesRequest()}, {GetStatusAction, statusWire}, {AbsoluteMoveAction, moveWire}}
	if len(requests) != len(want) {
		t.Fatal("unexpected number of SOAP requests")
	}
	seen := map[string]bool{}
	for _, expected := range want {
		got := <-requests
		_, payload, ok := strings.Cut(string(got.body), `<s:Body>`)
		_, wantPayload, _ := strings.Cut(string(expected.body), `<s:Body>`)
		if got.action != expected.action || !ok || payload != wantPayload {
			t.Error("transport changed the codec's request payload")
		}
		fields := inspectUsernameToken(t, got.body)
		decoded, err := base64.StdEncoding.DecodeString(fields[2])
		if fields[0] != fixtureUsername || err != nil || len(decoded) != 16 || seen[fields[2]] {
			t.Error("expected a fresh 16-byte nonce for each request")
		}
		seen[fields[2]] = true
		created, err := time.Parse(time.RFC3339, fields[3])
		if err != nil || fields[3] != created.UTC().Format(time.RFC3339) || !strings.HasSuffix(fields[3], "Z") {
			t.Error("expected a canonical UTC Created timestamp")
		}
	}
}

func TestClientRejectsUnpinnedAndInvalidConfig(t *testing.T) {
	unused := fixtureRoundTripper(func(*http.Request) (*http.Response, error) {
		t.Fatal("invalid configuration or request attempted network I/O")
		return nil, nil
	})
	for _, raw := range []string{
		"", "//127.0.0.1/fixture", "http:127.0.0.1/fixture", "https://127.0.0.1/fixture", "http://localhost/fixture",
		"http://192.0.2.1/fixture", "http://127.0.0.1", "http://127.0.0.1:/fixture", "http://127.0.0.1:99999/fixture", "http://127.0.0.1:0/fixture",
		"http://u:synthetic-secret@127.0.0.1/fixture", "http://127.0.0.1/fixture?", "http://127.0.0.1/fixture#", "http://127.0.0.1/fixture?synthetic-secret",
		"http://127.0.0.1/unescaped space", "http://[::1%25zone]/fixture", "http://[127.0.0.1]/fixture", "http://127.0.0.1/" + strings.Repeat("a", maxEndpointBytes),
	} {
		if _, err := NewClient(ClientConfig{MediaEndpoint: raw}, unused); err != ErrBadRequest {
			t.Errorf("unexpected validation result: %v", err)
		}
	}
	for _, rt := range []http.RoundTripper{nil, (*http.Transport)(nil), fixtureRoundTripper(nil), http.DefaultTransport} {
		if _, err := NewClient(ClientConfig{MediaEndpoint: fixtureMedia}, rt); err != ErrBadRequest {
			t.Errorf("accepted missing or automatically proxying transport: %v", err)
		}
	}
	for _, cfg := range []ClientConfig{
		{MediaEndpoint: fixtureMedia, PTZEndpoint: "http://localhost/ptz"},
		{MediaEndpoint: fixtureMedia, Timeout: -time.Second},
		{MediaEndpoint: fixtureMedia, Timeout: maxClientTimeout + time.Nanosecond},
		{MediaEndpoint: fixtureMedia, Password: "missing-username"},
		{MediaEndpoint: fixtureMedia, Username: "bad\x00name"},
		{MediaEndpoint: fixtureMedia, Username: strings.Repeat("&", maxCredentialBytes+1)},
		{MediaEndpoint: fixtureMedia, Username: "fixture", Password: strings.Repeat("p", maxCredentialBytes+1)},
	} {
		if _, err := NewClient(cfg, unused); err != ErrBadRequest {
			t.Errorf("unexpected configuration result: %v", err)
		}
	}
	c, err := NewClient(ClientConfig{PTZEndpoint: "http://[::1]:22873/fixture"}, unused)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.GetProfiles(context.Background()); err != ErrBadRequest {
		t.Errorf("unconfigured media service: %v", err)
	}
	if _, err := c.GetStatus(context.Background(), ""); err != ErrBadRequest {
		t.Errorf("invalid token: %v", err)
	}
	if err := c.AbsoluteMove(context.Background(), "fixture", Position{Pan: math.NaN()}); err != ErrBadRequest {
		t.Errorf("non-finite position: %v", err)
	}
}

func TestClientFixtureRedirectDenied(t *testing.T) {
	var redirects, calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.RequestURI != "/fixture" {
			redirects.Add(1)
			w.WriteHeader(http.StatusOK)
			return
		}
		calls.Add(1)
		w.Header().Set("Location", "/same-origin-unpinned")
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer s.Close()
	transport := &http.Transport{}
	defer transport.CloseIdleConnections()
	c, err := NewClient(ClientConfig{MediaEndpoint: s.URL + "/fixture", Username: fixtureUsername, Password: fixturePassword}, transport)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.GetProfiles(context.Background()); err != ErrUnavailable || calls.Load() != 1 || redirects.Load() != 0 {
		t.Fatalf("redirect was not rejected: %v", err)
	}
}

func TestClientResponseBoundsAndErrors(t *testing.T) {
	const secret = "synthetic-private-transport-or-fault-text"
	const authFault = `<s:Fault><s:Reason><s:Text>wrong password: ` + secret + `</s:Text></s:Reason></s:Fault>`
	const otherFault = `<s:Fault><s:Reason><s:Text>` + secret + `</s:Text></s:Reason></s:Fault>`
	for _, tc := range []struct {
		name     string
		status   int
		body     string
		size     int64
		wireErr  error
		readErr  error
		want     error
		wantRead bool
	}{
		{name: "unauthorized", status: 401, want: ErrAuthRejected},
		{name: "forbidden", status: 403, want: ErrAuthRejected},
		{name: "authentication fault", status: 500, body: envelopeStart + authFault + envelopeEnd, want: ErrAuthRejected, wantRead: true},
		{name: "other fault", status: 500, body: envelopeStart + otherFault + envelopeEnd, want: ErrUnavailable, wantRead: true},
		{name: "malformed XML", status: 200, body: `<bad:` + secret, want: errMalformed, wantRead: true},
		{name: "declared too large", status: 200, size: MaxResponseBytes + 1, want: errLimit},
		{name: "stream too large", status: 200, size: -1, body: strings.Repeat("x", 2*MaxResponseBytes), want: errLimit, wantRead: true},
		{name: "transport detail", status: 200, wireErr: errors.New(secret), want: ErrUnavailable},
		{name: "response read detail", status: 200, readErr: errors.New(secret), want: ErrUnavailable, wantRead: true},
		{name: "transport timeout without context deadline", status: 200, wireErr: context.DeadlineExceeded, want: ErrUnavailable},
		{name: "invalid transport status", status: 0, want: ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := &fixtureBody{Reader: strings.NewReader(tc.body)}
			if tc.readErr != nil {
				body.Reader = fixtureReader(func([]byte) (int, error) { return 0, tc.readErr })
			}
			calls := 0
			c, err := NewClient(ClientConfig{MediaEndpoint: fixtureMedia}, fixtureRoundTripper(func(r *http.Request) (*http.Response, error) {
				calls++
				request, err := io.ReadAll(r.Body)
				r.Body.Close()
				if err != nil || string(request) != string(MarshalGetProfilesRequest()) || r.GetBody != nil {
					t.Error("unexpected unauthenticated request or replay support")
				}
				return &http.Response{StatusCode: tc.status, ContentLength: tc.size, Body: body}, tc.wireErr
			}))
			if err != nil {
				t.Fatal(err)
			}
			_, err = c.GetProfiles(context.Background())
			if !errors.Is(err, tc.want) || strings.Contains(err.Error(), secret) || errors.Is(err, tc.wireErr) || errors.Is(err, tc.readErr) {
				t.Fatalf("unexpected public error: %v", err)
			}
			if !body.closed || calls != 1 || (body.reads > 0) != tc.wantRead || body.bytes > MaxResponseBytes+1 {
				t.Fatal("unexpected retry or response body lifecycle")
			}
		})
	}
}

type fixtureBody struct {
	io.Reader
	closed       bool
	reads, bytes int
}

func (b *fixtureBody) Read(p []byte) (int, error) {
	b.reads++
	n, err := b.Reader.Read(p)
	b.bytes += n
	return n, err
}

func (b *fixtureBody) Close() error { b.closed = true; return nil }

type fixtureReader func([]byte) (int, error)

func (f fixtureReader) Read(p []byte) (int, error) { return f(p) }

func TestClientDeadlineIncludesResponseBody(t *testing.T) {
	for _, deadlineInBody := range []bool{false, true} {
		var called bool
		var body *fixtureBody
		c, err := NewClient(ClientConfig{MediaEndpoint: fixtureMedia, Timeout: 100 * time.Millisecond}, fixtureRoundTripper(func(r *http.Request) (*http.Response, error) {
			called = true
			r.Body.Close()
			if _, ok := r.Context().Deadline(); !ok {
				t.Fatal("request missing deadline")
			}
			if !deadlineInBody {
				<-r.Context().Done()
				return nil, r.Context().Err()
			}
			body = &fixtureBody{Reader: fixtureReader(func([]byte) (int, error) {
				<-r.Context().Done()
				return 0, r.Context().Err()
			})}
			return &http.Response{StatusCode: 200, Body: body}, nil
		}))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancelCause(context.Background())
		cancel(errors.New("synthetic-cancel-cause"))
		if _, err := c.GetProfiles(ctx); err != context.Canceled || called {
			t.Fatalf("already-canceled caller invoked transport or leaked its cause: %v", err)
		}
		ctx, stop := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		if _, err := c.GetProfiles(ctx); err != ErrTimeout || called {
			t.Fatalf("expired caller invoked transport or returned wrong error: %v", err)
		}
		stop()
		if _, err := c.GetProfiles(context.Background()); err != ErrTimeout || !called || (deadlineInBody && (body == nil || !body.closed)) {
			t.Fatalf("deadline not enforced or body not closed: %v", err)
		}
	}
}
