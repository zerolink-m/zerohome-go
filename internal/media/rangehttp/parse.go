package rangehttp

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strings"
)

// MaxRanges is Starlette 1.10.0's limit on comma-delimited members, including
// empty and invalid ones. Exceeding it ignores the Range and serves the whole body.
const MaxRanges = 100

// MaxRangeHeaderBytes bounds parsing even when Serve is called without a
// net/http server. Exceeding it ignores the Range and serves the whole body.
const MaxRangeHeaderBytes = 32 * 1024

type rangeProblem string

const (
	malformed     rangeProblem = "Malformed range header."
	unsupported   rangeProblem = "Only support bytes range"
	missing       rangeProblem = "Range header: range must be requested"
	reversed      rangeProblem = "Range header: start must be less than end"
	unsatisfiable rangeProblem = "unsatisfiable" // never sent as a response body
)

type span struct{ start, end int64 } // end is exclusive

func (s span) length() int64 { return s.end - s.start }

func (s span) contentRange(size int64) string {
	return fmt.Sprintf("bytes %d-%d/%d", s.start, s.end-1, size)
}

func parseRange(header string, size int64) ([]span, rangeProblem) {
	if len(header) > MaxRangeHeaderBytes {
		return nil, ""
	}
	unit, members, ok := strings.Cut(header, "=")
	if !ok {
		return nil, malformed
	}
	if unit = trimHeaderSpace(unit); len(unit) != len("bytes") || !strings.EqualFold(unit, "bytes") {
		return nil, unsupported
	}
	if strings.Count(members, ",") >= MaxRanges {
		return nil, ""
	}

	var spans []span
	invalidOrder := false
	for member := range strings.SplitSeq(members, ",") {
		startStr, endStr, ok := strings.Cut(member, "-")
		if !ok {
			continue
		}
		startStr, endStr = trimHeaderSpace(startStr), trimHeaderSpace(endStr)
		start, end := int64(0), size
		if startStr == "" {
			suffix, ok := rangeInt(endStr)
			if !ok {
				continue
			}
			if suffix < 0 {
				return nil, unsatisfiable
			}
			if suffix < size {
				start = size - suffix
			}
		} else {
			start, ok = rangeInt(startStr)
			if !ok {
				continue
			}
			if endStr != "" {
				last, ok := rangeInt(endStr)
				if !ok {
					continue
				}
				if last < size {
					end = last + 1
				}
			}
		}
		if start < 0 || start >= size {
			return nil, unsatisfiable
		}
		invalidOrder = invalidOrder || start >= end
		spans = append(spans, span{start, end})
	}
	if len(spans) == 0 {
		return nil, missing
	}
	if invalidOrder {
		return nil, reversed
	}

	slices.SortFunc(spans, func(a, b span) int { return cmp.Compare(a.start, b.start) })
	merged := spans[:1]
	for _, s := range spans[1:] {
		last := &merged[len(merged)-1]
		if s.start <= last.end {
			last.end = max(last.end, s.end)
		} else {
			merged = append(merged, s)
		}
	}
	return merged, ""
}

// ASGI's Headers decodes request header bytes as Latin-1. Match Python's
// str.strip on that alphabet rather than interpreting obs-text as UTF-8.
func trimHeaderSpace(s string) string {
	isSpace := func(b byte) bool {
		return b == ' ' || b >= '\t' && b <= '\r' || b >= 0x1c && b <= 0x1f || b == 0x85 || b == 0xa0
	}
	for len(s) != 0 && isSpace(s[0]) {
		s = s[1:]
	}
	for len(s) != 0 && isSpace(s[len(s)-1]) {
		s = s[:len(s)-1]
	}
	return s
}

// rangeInt mirrors Python int on Latin-1 header tokens: an optional sign,
// decimal digits, and underscores between digits. It saturates without big
// integers: values beyond int64 compare the same way for all int64 sizes.
func rangeInt(s string) (int64, bool) {
	if s == "" {
		return 0, false
	}
	negative := s[0] == '-'
	if negative || s[0] == '+' {
		s = s[1:]
	}
	const maxDigits = 4300 // CPython's default decimal conversion limit
	var n int64
	digits := 0
	previousDigit := false
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b == '_' && previousDigit {
			previousDigit = false
			continue
		}
		if b < '0' || b > '9' || digits == maxDigits {
			return 0, false
		}
		digits++
		previousDigit = true
		digit := int64(b - '0')
		if n > (math.MaxInt64-digit)/10 {
			n = math.MaxInt64
		} else {
			n = n*10 + digit
		}
	}
	if negative {
		n = -n
	}
	return n, previousDigit
}
