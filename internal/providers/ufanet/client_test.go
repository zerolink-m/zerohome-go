package ufanet

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func fixtureClient(t *testing.T, responses map[string]FixtureResponse) *Client {
	t.Helper()
	transport, err := NewFixtureTransport(responses)
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewFixtureClient(vectorHost, transport)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestFixtureFetchPinnedDescriptors(t *testing.T) {
	responses := map[string]FixtureResponse{
		liveURL:    {Body: "live bytes", ContentType: "video/mp2t"},
		archiveURL: {Body: "archive bytes"},
	}
	client := fixtureClient(t, responses)
	delete(responses, liveURL) // Transport owns its immutable copy.
	codec := testCodec(t, vectorSecret)
	for _, tc := range []struct {
		token, scope, body, contentType string
		elapsed                         int64
	}{
		{liveToken, LiveScope, "live bytes", "video/mp2t", 3600},
		{archiveToken, archiveScope, "archive bytes", "", 10800},
	} {
		data, contentType, err := client.FetchResource(t.Context(), codec, tc.token, 12, tc.scope, time.Unix(vectorTime+tc.elapsed, 0))
		if err != nil || string(data) != tc.body || contentType != tc.contentType {
			t.Fatalf("unexpected resource result: %v", err)
		}
	}
}

func TestMediaRejectedBeforeTransport(t *testing.T) {
	if _, err := NewFixtureClient(vectorHost, nil); err != ErrInvalidMediaConfig {
		t.Fatal("accepted missing fixture transport")
	}
	if _, err := NewFixtureClient(vectorHost, &FixtureTransport{}); err != ErrInvalidMediaConfig {
		t.Fatal("accepted zero-value fixture transport")
	}
	transport, err := NewFixtureTransport(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewFixtureClient("ufanet.ru", transport); err != ErrInvalidMediaConfig {
		t.Fatal("accepted invalid fixture host")
	}
	var zero Client
	if _, err := zero.FetchPlaylist(t.Context(), liveURL); err != ErrInvalidMediaConfig {
		t.Fatal("zero-value client did not fail closed")
	}
	client := &Client{host: vectorHost, transport: mediaRoundTripFunc(func(*http.Request) (*http.Response, error) {
		t.Fatal("invalid input reached transport")
		return nil, nil
	})}
	for _, raw := range []string{
		"http://cam.ufanet.ru/x", "https://cam.ufanet.ru:444/x", "https://cam.ufanet.ru:/x",
		"https://other.ufanet.ru/x", "https://cam.ufanet.ru.invalid/x", "https://cam.ufanet.ru./x",
		"https://user:pass@cam.ufanet.ru/x", "https://cam.ufanet.ru/x#", "//cam.ufanet.ru/x",
		"https://cam.ufanet.ru/x?bad=%xx", "https://cam.ufanet.ru\\x", "https://cam.ufanet.ru/x\r\n",
	} {
		if body, err := client.FetchPlaylist(t.Context(), raw); err != ErrInvalidMediaURL || body != "" {
			t.Fatal("invalid destination did not fail closed")
		}
	}
	codec := testCodec(t, vectorSecret)
	now := time.Unix(vectorTime, 0)
	otherHostToken, err := codec.SealResource(12, "https://other.ufanet.ru/x", "other.ufanet.ru", LiveScope, now)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		token, scope string
		id, elapsed  int64
	}{
		{otherHostToken, LiveScope, 12, 0}, {liveToken, LiveScope, 13, 0},
		{liveToken, archiveScope, 12, 0}, {liveToken, LiveScope, 12, 3601},
		{archiveToken, archiveScope, 12, 10801}, {"invalid", LiveScope, 12, 0},
	} {
		data, contentType, err := client.FetchResource(t.Context(), codec, tc.token, tc.id, tc.scope, now.Add(time.Duration(tc.elapsed)*time.Second))
		if err != ErrInvalidResource || data != nil || contentType != "" {
			t.Fatal("invalid descriptor did not fail closed")
		}
	}
}

func TestMediaFixturePlaylistAndSnapshot(t *testing.T) {
	const base = "https://cam.ufanet.ru/"
	for _, tc := range []struct {
		name, body, contentType string
		snapshot                bool
		wantErr                 error
	}{
		{"playlist", "\ufeff#EXTM3U\nsegment.ts\n", "text/plain", false, nil},
		{"playlist without magic", " #EXTM3U", "", false, ErrInvalidMedia},
		{"playlist invalid UTF-8", "#EXTM3U\n\xff", "", false, ErrInvalidMedia},
		{"playlist at limit", "#EXTM3U" + strings.Repeat("x", maxPlaylistBytes-7), "", false, nil},
		{"playlist over limit", "#EXTM3U" + strings.Repeat("x", maxPlaylistBytes-6), "", false, ErrMediaTooLarge},
		{"snapshot", "\xff\xd8synthetic", "IMAGE/JPEG; synthetic=true", true, nil},
		{"snapshot without magic", "synthetic", "image/jpeg", true, ErrInvalidMedia},
		{"snapshot without type", "\xff\xd8synthetic", "", true, ErrInvalidMedia},
		{"snapshot at limit", "\xff\xd8" + strings.Repeat("x", maxSnapshotBytes-2), "image/jpeg", true, nil},
		{"snapshot over limit", "\xff\xd8" + strings.Repeat("x", maxSnapshotBytes-1), "image/jpeg", true, ErrMediaTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := fixtureClient(t, map[string]FixtureResponse{base: {Body: tc.body, ContentType: tc.contentType}})
			var got string
			var err error
			if tc.snapshot {
				var data []byte
				data, err = client.FetchSnapshot(t.Context(), base)
				got = string(data)
			} else {
				got, err = client.FetchPlaylist(t.Context(), base)
			}
			want := strings.TrimPrefix(tc.body, "\ufeff")
			if tc.wantErr != nil {
				want = ""
			}
			if err != tc.wantErr || got != want {
				t.Fatalf("unexpected media result: got %d bytes, %v", len(got), err)
			}
		})
	}
}

func TestMediaStatusAndFixtureMiss(t *testing.T) {
	const target = "https://cam.ufanet.ru/target?token=synthetic-location"
	for _, code := range []int{201, 204, 206, 300, 301, 302, 304, 307, 308, 404, 500} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			client := fixtureClient(t, map[string]FixtureResponse{
				liveURL: {StatusCode: code, Location: target, Body: "synthetic-error-body", ContentType: "synthetic-error-header"},
				target:  {Body: "#EXTM3U"},
			})
			want := ErrMediaStatus
			if code >= 300 && code < 400 {
				want = ErrMediaRedirect
			}
			if body, err := client.FetchPlaylist(t.Context(), liveURL); err != want || body != "" {
				t.Fatalf("unexpected status result: %v", err)
			}
		})
	}
	client := fixtureClient(t, map[string]FixtureResponse{liveURL: {Body: "#EXTM3U"}})
	if body, err := client.FetchPlaylist(t.Context(), strings.Replace(liveURL, "token=synthetic&part=1", "part=1&token=synthetic", 1)); err != ErrMediaTransport || body != "" {
		t.Fatal("fixture miss did not fail closed")
	}
}

type mediaRoundTripFunc func(*http.Request) (*http.Response, error)

func (f mediaRoundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

type mediaTestBody struct {
	read   func([]byte) (int, error)
	closed bool
}

func (b *mediaTestBody) Read(p []byte) (int, error) { return b.read(p) }
func (b *mediaTestBody) Close() error {
	b.closed = true
	return errors.New("synthetic-close-detail")
}

func TestResourceReadLimitAndRedaction(t *testing.T) {
	codec := testCodec(t, vectorSecret)
	for _, tc := range []struct {
		name           string
		length         int64
		declaredLength int64
		readErr, rtErr error
		wantErr        error
		wantBytesRead  int64
	}{
		{"exact limit", maxResourceBytes, -1, nil, nil, nil, maxResourceBytes},
		{"unknown over limit", maxResourceBytes + 2, -1, nil, nil, ErrMediaTooLarge, maxResourceBytes + 1},
		{"understated length", maxResourceBytes + 2, 1, nil, nil, ErrMediaTooLarge, maxResourceBytes + 1},
		{"declared over limit", maxResourceBytes + 1, maxResourceBytes + 1, nil, nil, ErrMediaTooLarge, 0},
		{"read failure", 5, -1, errors.New("synthetic-read-detail"), nil, ErrMediaTransport, 5},
		{"transport failure", 5, -1, nil, errors.New("synthetic-transport-detail"), ErrMediaTransport, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var count int64
			body := &mediaTestBody{read: func(p []byte) (int, error) {
				n := min(int64(len(p)), tc.length-count)
				count += n
				if n == 0 {
					if tc.readErr != nil {
						return 0, tc.readErr
					}
					return 0, io.EOF
				}
				clear(p[:n])
				return int(n), nil
			}}
			calls := 0
			client := &Client{host: vectorHost, transport: mediaRoundTripFunc(func(req *http.Request) (*http.Response, error) {
				calls++
				if req.Method != http.MethodGet || req.URL.String() != liveURL || len(req.Header) != 0 {
					t.Fatal("unexpected fixture request")
				}
				return &http.Response{StatusCode: 200, Body: body, ContentLength: tc.declaredLength}, tc.rtErr
			})}
			data, contentType, err := client.FetchResource(t.Context(), codec, liveToken, 12, LiveScope, time.Unix(vectorTime, 0))
			if err != tc.wantErr || contentType != "" || !body.closed || calls != 1 || count != tc.wantBytesRead {
				t.Fatalf("unexpected exchange result: %v, %d reads bytes, %d exchanges, closed=%v", err, count, calls, body.closed)
			}
			if err != nil && data != nil || err == nil && int64(len(data)) != tc.length {
				t.Fatal("unexpected resource body")
			}
		})
	}
}

func TestMediaTotalDeadlineAndCancellation(t *testing.T) {
	calls := 0
	client := &Client{host: vectorHost, transport: mediaRoundTripFunc(func(req *http.Request) (*http.Response, error) {
		calls++
		deadline, ok := req.Context().Deadline()
		if !ok || time.Until(deadline) > 20*time.Second || time.Until(deadline) <= 0 {
			t.Fatal("missing or invalid total deadline")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("#EXTM3U"))}, nil
	})}
	if _, err := client.FetchPlaylist(t.Context(), liveURL); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(errors.New("synthetic-private-cause"))
	if _, err := client.FetchPlaylist(ctx, liveURL); err != context.Canceled || calls != 1 {
		t.Fatal("canceled fetch reached transport or exposed cancellation cause")
	}

	for _, phase := range []string{"exchange", "body"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			wantDeadline, _ := ctx.Deadline()
			body := &mediaTestBody{}
			client := &Client{host: vectorHost, transport: mediaRoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if deadline, ok := req.Context().Deadline(); !ok || !deadline.Equal(wantDeadline) {
					t.Fatal("client did not preserve shorter caller deadline")
				}
				wait := func() {
					select {
					case <-req.Context().Done():
					case <-time.After(time.Second):
						t.Fatal("deadline did not interrupt fixture")
					}
				}
				if phase == "exchange" {
					wait()
					return nil, errors.New("synthetic-private-timeout")
				}
				body.read = func(p []byte) (int, error) {
					wait()
					return copy(p, "#EXTM3U"), io.EOF
				}
				return &http.Response{StatusCode: 200, Body: body}, nil
			})}
			if data, err := client.FetchPlaylist(ctx, liveURL); err != context.DeadlineExceeded || data != "" || phase == "body" && !body.closed {
				t.Fatalf("unexpected deadline result: %v", err)
			}
		})
	}
}
