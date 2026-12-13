package rangehttp_test

import (
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/zerolink-m/zerohome-go/internal/media/rangehttp"
)

const (
	data         = "0123456789"
	etag         = `"5d120cb402149871b4004a6fbbed0219"`
	lastModified = "Thu, 01 Jan 1970 00:00:00 GMT"
)

var media = rangehttp.Representation{Size: int64(len(data)), ContentType: "video/mp2t", ETag: etag, LastModified: lastModified}

func serve(t *testing.T, method string, headers http.Header, src io.ReaderAt, rep rangehttp.Representation) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	if err := rangehttp.Serve(w, &http.Request{Method: method, Header: headers}, src, rep); err != nil {
		t.Fatal(err)
	}
	return w
}

func str(s string) *string { return &s }

func TestRange(t *testing.T) {
	for _, tc := range []struct {
		name     string
		header   *string
		status   int
		interval string
		body     string
	}{
		{"absent", nil, 200, "", data},
		{"pinned HLS partial", str("bytes=0-2"), 206, "bytes 0-2/10", "012"},
		{"pinned HLS outside", str("bytes=50-60"), 416, "bytes */10", ""},
		{"open ended", str("bytes=6-"), 206, "bytes 6-9/10", "6789"},
		{"suffix", str("bytes=-3"), 206, "bytes 7-9/10", "789"},
		{"oversized suffix", str("bytes=-18446744073709551616"), 206, "bytes 0-9/10", data},
		{"oversized end", str("bytes=8-18446744073709551616"), 206, "bytes 8-9/10", "89"},
		{"oversized start", str("bytes=18446744073709551616-"), 416, "bytes */10", ""},
		{"clamp", str("bytes=8-10"), 206, "bytes 8-9/10", "89"},
		{"case whitespace and numerals", str(" BYTES\t= \xa0+0 - 0_2 "), 206, "bytes 0-2/10", "012"},
		{"skip junk", str("bytes=oops, -, ,x-1,4-4,9-quux"), 206, "bytes 4-4/10", "4"},
		{"merge overlap and adjacency", str("bytes=5-6,1-3,3-4,5-6"), 206, "bytes 1-6/10", "123456"},
		{"mixed satisfiability", str("bytes=1-2,10-"), 416, "bytes */10", ""},
		{"outside has priority over reversal", str("bytes=8-2,10-"), 416, "bytes */10", ""},
		{"zero suffix", str("bytes=-0"), 416, "bytes */10", ""},
		{"negative suffix", str("bytes=--1"), 416, "bytes */10", ""},
		{"empty header", str(""), 400, "", "Malformed range header."},
		{"no separator", str("bytes"), 400, "", "Malformed range header."},
		{"wrong unit", str("items=0-2"), 400, "", "Only support bytes range"},
		{"no numeric member", str("bytes=-, nope, x-2"), 400, "", "Range header: range must be requested"},
		{"reversed", str("bytes=7-2"), 400, "", "Range header: start must be less than end"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := make(http.Header)
			if tc.header != nil {
				h.Set("Range", *tc.header)
			}
			w := serve(t, http.MethodGet, h, strings.NewReader(data), media)
			if w.Code != tc.status || w.Body.String() != tc.body {
				t.Fatalf("got %d %q, want %d %q", w.Code, w.Body, tc.status, tc.body)
			}
			typ, ranges, tag, modified := media.ContentType, "bytes", etag, lastModified
			if tc.status >= 400 {
				typ, ranges, tag, modified = "text/plain; charset=utf-8", "", "", ""
			}
			assertHeaders(t, w.Result().Header, map[string]string{
				"Content-Range": tc.interval, "Content-Length": strconv.Itoa(len(tc.body)), "Content-Type": typ,
				"Accept-Ranges": ranges, "ETag": tag, "Last-Modified": modified,
			})
		})
	}
}

func assertHeaders(t *testing.T, h http.Header, expected map[string]string) {
	t.Helper()
	for k, want := range expected {
		if got := h.Get(k); got != want {
			t.Errorf("%s = %q, want %q", k, got, want)
		}
	}
}

func TestIfRangeAndOtherPreconditions(t *testing.T) {
	for _, tc := range []struct {
		name string
		v    []string
		want int
	}{
		{"absent", nil, 206},
		{"exact ETag", []string{etag}, 206},
		{"exact date", []string{lastModified}, 206},
		{"weak ETag", []string{"W/" + etag}, 200},
		{"stale ETag", []string{`"stale"`}, 200},
		{"same instant different format", []string{"Thursday, 01-Jan-70 00:00:00 GMT"}, 200},
		{"stale date", []string{"Fri, 02 Jan 1970 00:00:00 GMT"}, 200},
		{"not a standalone tag", []string{etag + `, "other"`}, 200},
		{"empty", []string{""}, 200},
		{"first value wins", []string{`"stale"`, etag}, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// These would affect a Go ServeContent response; FileResponse ignores them.
			h := http.Header{"Range": {"bytes=0-2", "bytes=50-60"}, "If-Range": tc.v}
			h.Set("If-Match", `"wrong"`)
			h.Set("If-None-Match", etag)
			h.Set("If-Modified-Since", lastModified)
			h.Set("If-Unmodified-Since", "Wed, 31 Dec 1969 00:00:00 GMT")
			w := serve(t, http.MethodGet, h, strings.NewReader(data), media)
			wantBody := data
			if tc.want == 206 {
				wantBody = "012"
			}
			if w.Code != tc.want || w.Body.String() != wantBody {
				t.Fatalf("got %d %q, want %d %q", w.Code, w.Body, tc.want, wantBody)
			}
		})
	}
	for _, method := range []string{http.MethodGet, http.MethodPost} {
		h := http.Header{"Range": {"malformed"}}
		if method == http.MethodGet {
			// If-Range is checked before Range is parsed.
			h.Set("If-Range", "stale")
		}
		w := serve(t, method, h, strings.NewReader(data), media)
		if w.Code != 200 || w.Body.String() != data {
			t.Fatalf("%s: %d %q", method, w.Code, w.Body)
		}
	}
	// The pinned HLS wire test also checks an unconditional full response to matching If-None-Match.
	h := make(http.Header)
	h.Set("If-None-Match", etag)
	w := serve(t, http.MethodGet, h, strings.NewReader(data), media)
	if w.Code != 200 || w.Body.String() != data {
		t.Fatalf("matching If-None-Match: %d %q", w.Code, w.Body)
	}
}

func TestMultipartAndHead(t *testing.T) {
	h := http.Header{"Range": {"bytes=9-9,1-2"}}
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		var src io.ReaderAt = strings.NewReader(data)
		if method == http.MethodHead {
			src = noRead{t}
		}
		w := serve(t, method, h, src, media)
		if w.Code != 206 {
			t.Fatalf("%s: got status %d", method, w.Code)
		}
		typ, params, err := mime.ParseMediaType(w.Header().Get("Content-Type"))
		b := params["boundary"]
		if err != nil || typ != "multipart/byteranges" || !regexp.MustCompile(`^[0-9a-f]{26}$`).MatchString(b) {
			t.Fatalf("unexpected multipart type %q (%v)", w.Header().Get("Content-Type"), err)
		}
		want := fmt.Sprintf("--%[1]s\r\nContent-Type: video/mp2t\r\nContent-Range: bytes 1-2/10\r\n\r\n12\r\n--%[1]s\r\nContent-Type: video/mp2t\r\nContent-Range: bytes 9-9/10\r\n\r\n9\r\n--%[1]s--", b)
		assertHeaders(t, w.Result().Header, map[string]string{"Content-Length": "211", "Content-Range": "", "Accept-Ranges": "bytes", "ETag": etag, "Last-Modified": lastModified})
		if method == http.MethodHead {
			want = ""
		}
		if w.Body.String() != want {
			t.Fatalf("%s body = %q, want %q", method, w.Body, want)
		}
	}
	for _, tc := range []struct {
		values []string
		status int
		length string
	}{
		{nil, 200, "10"}, {[]string{"bytes=0-2"}, 206, "3"}, {[]string{"broken"}, 400, "23"}, {[]string{"bytes=50-"}, 416, "0"},
	} {
		w := serve(t, http.MethodHead, http.Header{"Range": tc.values}, noRead{t}, media)
		if w.Code != tc.status || w.Body.Len() != 0 || w.Header().Get("Content-Length") != tc.length {
			t.Fatalf("HEAD %v: got %d %q, length %q", tc.values, w.Code, w.Body, w.Header().Get("Content-Length"))
		}
	}
}

type noRead struct{ t *testing.T }

func (r noRead) ReadAt([]byte, int64) (int, error) {
	r.t.Fatal("unexpected source read")
	return 0, io.EOF
}

func TestRangeLimit(t *testing.T) {
	if rangehttp.MaxRanges != 100 {
		t.Fatal("Starlette range limit changed")
	}
	for _, tc := range []struct {
		count int
		want  int
	}{
		{100, 206}, {101, 200},
	} {
		// Empty and ignored members count before parsing or merging.
		h := http.Header{"Range": {"bytes=0-2" + strings.Repeat(",", tc.count-1)}}
		w := serve(t, http.MethodGet, h, strings.NewReader(data), media)
		if w.Code != tc.want {
			t.Fatalf("%d members: got %d, want %d", tc.count, w.Code, tc.want)
		}
	}
}

func TestRangeHeaderByteLimit(t *testing.T) {
	const prefix = "bytes=0-2,"
	v := prefix + strings.Repeat("a", rangehttp.MaxRangeHeaderBytes-len(prefix))
	for _, tc := range []struct {
		value string
		want  int
	}{{v, 206}, {v + "a", 200}} {
		w := serve(t, http.MethodGet, http.Header{"Range": {tc.value}}, strings.NewReader(data), media)
		if w.Code != tc.want {
			t.Fatalf("%d bytes: got %d, want %d", len(tc.value), w.Code, tc.want)
		}
	}
}

func TestFileHeadersVersusOuterHeaders(t *testing.T) {
	rep := media
	rep.Headers = http.Header{"Cache-Control": {"public"}, "Content-Disposition": {`attachment; filename="segment.ts"`}}
	for _, tc := range []struct {
		rangeValue string
		want       int
	}{{"bytes=0-2", 206}, {"broken", 400}, {"bytes=50-", 416}} {
		w := httptest.NewRecorder()
		w.Header().Set("Cursed-Code", "017")
		r := &http.Request{Method: http.MethodGet, Header: http.Header{"Range": {tc.rangeValue}}}
		if err := rangehttp.Serve(w, r, strings.NewReader(data), rep); err != nil {
			t.Fatal(err)
		}
		if w.Code != tc.want {
			t.Fatalf("got %d, want %d", w.Code, tc.want)
		}
		cache, disposition := "", ""
		if tc.want == 206 {
			cache, disposition = "public", `attachment; filename="segment.ts"`
		}
		assertHeaders(t, w.Result().Header, map[string]string{
			"Cursed-Code": "017", "Cache-Control": cache, "Content-Disposition": disposition,
		})
	}
}

func TestEmptyRepresentation(t *testing.T) {
	rep := rangehttp.Representation{}
	w := serve(t, http.MethodGet, nil, noRead{t}, rep)
	if w.Code != 200 || w.Body.Len() != 0 {
		t.Fatalf("empty full response: %d %q", w.Code, w.Body)
	}
	assertHeaders(t, w.Result().Header, map[string]string{"Content-Length": "0", "Content-Type": "application/octet-stream"})
	for _, v := range []string{"bytes=0-", "bytes=-3"} {
		w := serve(t, http.MethodGet, http.Header{"Range": {v}}, noRead{t}, rep)
		if w.Code != 416 || w.Body.Len() != 0 {
			t.Fatalf("empty range response: %d %q", w.Code, w.Body)
		}
		assertHeaders(t, w.Result().Header, map[string]string{"Content-Range": "bytes */0", "Content-Length": "0"})
	}
}

func TestTransferFailureAndLengthOverflow(t *testing.T) {
	w := httptest.NewRecorder()
	err := rangehttp.Serve(w, &http.Request{Method: http.MethodGet}, strings.NewReader("short"), media)
	if !errors.Is(err, io.ErrUnexpectedEOF) || w.Code != 200 || w.Body.String() != "short" {
		t.Fatalf("short source: error %v, status %d body %q", err, w.Code, w.Body)
	}
	w = httptest.NewRecorder()
	h := http.Header{"Range": {"bytes=0-0,2-"}}
	err = rangehttp.Serve(w, &http.Request{Method: http.MethodGet, Header: h}, noRead{t}, rangehttp.Representation{Size: math.MaxInt64})
	if err == nil || len(w.Header()) != 0 || w.Body.Len() != 0 {
		t.Fatalf("multipart overflow should fail before sending: %v, %v, %q", err, w.Header(), w.Body)
	}
}
