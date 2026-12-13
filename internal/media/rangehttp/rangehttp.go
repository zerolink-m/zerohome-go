// Package rangehttp serves already-selected media bytes with the Range and
// If-Range behavior of Starlette 1.10.0's default-200 FileResponse.
package rangehttp

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
)

// Representation describes a stable byte source. ETag and LastModified are
// optional, preformatted response header values, matched verbatim by If-Range.
// ContentType is the final media type (default application/octet-stream).
// Metadata must be trusted, valid HTTP header values.
type Representation struct {
	Size         int64
	ContentType  string
	ETag         string
	LastModified string

	// Headers are extra file headers (e.g. Content-Disposition or Cache-Control).
	// They are applied only for 200 and 206; managed headers take precedence.
	Headers http.Header
}

// Serve writes a response from src without opening or closing it. The caller
// owns the source and must ensure Size matches its length. Serve does not
// evaluate any preconditions other than If-Range. Headers already on w that
// are not managed by Serve are preserved, including on 400 and 416.
//
// A malformed or unsatisfiable request is handled as an HTTP response, not a
// Go error. Errors are for invalid inputs or transfer failures; a transfer
// error may occur after headers have been sent.
func Serve(w http.ResponseWriter, r *http.Request, src io.ReaderAt, rep Representation) error {
	if rep.Size < 0 || src == nil {
		return errors.New("rangehttp: invalid byte source or size")
	}
	if rep.ContentType == "" {
		rep.ContentType = "application/octet-stream"
	}

	var spans []span
	method := strings.ToUpper(r.Method)
	head := method == http.MethodHead
	values := r.Header.Values("Range")
	if (method == http.MethodGet || head) && len(values) != 0 && useRange(r.Header.Values("If-Range"), rep) {
		var problem rangeProblem
		spans, problem = parseRange(values[0], rep.Size)
		if problem != "" {
			return writeRangeError(w, head, rep.Size, problem)
		}
	}

	status := http.StatusOK
	length := rep.Size
	contentType := rep.ContentType
	var contentRange string
	var parts []string
	var closing string
	switch len(spans) {
	case 0:
	case 1:
		status = http.StatusPartialContent
		length = spans[0].length()
		contentRange = spans[0].contentRange(rep.Size)
	default:
		status = http.StatusPartialContent
		var token [13]byte
		_, _ = rand.Read(token[:]) // Go's crypto/rand.Read always fills the buffer or terminates.
		boundary := hex.EncodeToString(token[:])
		contentType = "multipart/byteranges; boundary=" + boundary
		closing = "--" + boundary + "--"
		parts = make([]string, len(spans))
		length = int64(len(closing))
		for i, s := range spans {
			parts[i] = fmt.Sprintf("--%s\r\nContent-Type: %s\r\nContent-Range: %s\r\n\r\n", boundary, rep.ContentType, s.contentRange(rep.Size))
			framing := int64(len(parts[i])) + 2 // CRLF after the data
			if s.length() > math.MaxInt64-length-framing {
				return errors.New("rangehttp: multipart response length exceeds int64")
			}
			length += s.length() + framing
		}
	}

	h := w.Header()
	for name, values := range rep.Headers {
		h[http.CanonicalHeaderKey(name)] = slices.Clone(values)
	}
	h.Set("Accept-Ranges", "bytes")
	h.Set("Content-Type", contentType)
	h.Set("Content-Length", strconv.FormatInt(length, 10))
	setOptional(h, "Content-Range", contentRange)
	setOptional(h, "Etag", rep.ETag)
	setOptional(h, "Last-Modified", rep.LastModified)
	w.WriteHeader(status)

	if head {
		return nil
	}
	switch len(spans) {
	case 0:
		return copySpan(w, src, span{0, rep.Size})
	case 1:
		return copySpan(w, src, spans[0])
	default:
		for i, s := range spans {
			if _, err := io.WriteString(w, parts[i]); err != nil {
				return err
			}
			if err := copySpan(w, src, s); err != nil {
				return err
			}
			if _, err := io.WriteString(w, "\r\n"); err != nil {
				return err
			}
		}
		_, err := io.WriteString(w, closing)
		return err
	}
}

func useRange(values []string, rep Representation) bool {
	if len(values) == 0 {
		return true
	}
	v := values[0]
	return v != "" && !strings.HasPrefix(v, "W/") && (v == rep.ETag || v == rep.LastModified)
}

func setOptional(h http.Header, name, value string) {
	if value == "" {
		h.Del(name)
	} else {
		h.Set(name, value)
	}
}

func writeRangeError(w http.ResponseWriter, head bool, size int64, problem rangeProblem) error {
	status, body := http.StatusBadRequest, string(problem)
	var contentRange string
	if problem == unsatisfiable {
		status, body = http.StatusRequestedRangeNotSatisfiable, ""
		contentRange = fmt.Sprintf("bytes */%d", size)
	}
	h := w.Header()
	h.Del("Accept-Ranges")
	h.Del("Etag")
	h.Del("Last-Modified")
	setOptional(h, "Content-Range", contentRange)
	h.Set("Content-Type", "text/plain; charset=utf-8")
	h.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	if head || body == "" {
		return nil
	}
	_, err := io.WriteString(w, body)
	return err
}

func copySpan(w io.Writer, src io.ReaderAt, s span) error {
	if s.length() == 0 {
		return nil
	}
	_, err := io.CopyN(w, io.NewSectionReader(src, s.start, s.length()), s.length())
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}
