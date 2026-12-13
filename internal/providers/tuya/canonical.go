package tuya

import (
	"bytes"
	"errors"
	"math"
	"net/url"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	maxQueryKeys  = 64
	maxQueryPairs = 256
	maxQueryBytes = 8 << 10 // raw; form encoding can expand this by up to 3x
	maxBodyBytes  = 1 << 20
	maxBodyDepth  = 64
	maxBodyNodes  = 1 << 16
)

var errQueryLimit = errors.New("tuya: query exceeds size limit")

// CanonicalizeQuery returns the signed raw query and the form-encoded wire
// query (neither includes '?'). Keys are sorted; []any and []string expand in
// their original order. Top-level nil is omitted and booleans are lowercase;
// inside lists, nil is "None" and booleans are "True" or "False", as with
// Python str(). Values otherwise support strings, builtin integers, and
// finite float64. Nested collections and line breaks are rejected.
func CanonicalizeQuery(query map[string]any) (raw, wire string, err error) {
	if len(query) > maxQueryKeys {
		return "", "", errQueryLimit
	}
	keys := make([]string, 0, len(query))
	for k := range query {
		if len(k) > maxQueryBytes {
			return "", "", errQueryLimit
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var signed, encoded strings.Builder
	pairs := 0
	add := func(key string, value any, repeated bool) error {
		var text string
		switch v := value.(type) {
		case nil:
			text = "None" // only list elements reach add with nil
		case string:
			text = v
		case bool:
			text = strconv.FormatBool(v)
			if repeated {
				if v {
					text = "True"
				} else {
					text = "False"
				}
			}
		default:
			var ok bool
			text, ok = number(v)
			if !ok {
				return errors.New("tuya: unsupported query value")
			}
		}
		separator := 0
		if pairs != 0 {
			separator = 1
		}
		if pairs == maxQueryPairs || len(text) > maxQueryBytes-signed.Len()-len(key)-1-separator {
			return errQueryLimit
		}
		if !validQueryText(text) {
			return errors.New("tuya: invalid query value")
		}
		if pairs != 0 {
			signed.WriteByte('&')
			encoded.WriteByte('&')
		}
		signed.WriteString(key)
		signed.WriteByte('=')
		signed.WriteString(text)
		encoded.WriteString(url.QueryEscape(key))
		encoded.WriteByte('=')
		encoded.WriteString(url.QueryEscape(text))
		pairs++
		return nil
	}
	for _, key := range keys {
		if !validQueryText(key) {
			return "", "", errors.New("tuya: invalid query key")
		}
		switch v := query[key].(type) {
		case nil:
			continue
		case []any:
			if len(v) > maxQueryPairs-pairs {
				return "", "", errQueryLimit
			}
			for _, item := range v {
				if err := add(key, item, true); err != nil {
					return "", "", err
				}
			}
		case []string:
			if len(v) > maxQueryPairs-pairs {
				return "", "", errQueryLimit
			}
			for _, item := range v {
				if err := add(key, item, true); err != nil {
					return "", "", err
				}
			}
		default:
			if err := add(key, v, false); err != nil {
				return "", "", err
			}
		}
	}
	return signed.String(), encoded.String(), nil
}

func validQueryText(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsAny(s, "\x00\r\n")
}

// Member is one field in a JSON Object.
type Member struct {
	Key   string
	Value any
}

// Object represents a JSON object in insertion order, like a Python dict.
// Keys must be unique. A Go map is not accepted because sorting its keys
// would change the bytes signed by the reference implementation.
type Object []Member

var errBodyLimit = errors.New("tuya: body exceeds size or complexity limit")

// SerializeBody returns an independent copy of raw []byte, no body for nil,
// or compact UTF-8 JSON. Use Object, []any, []string, strings, bools, builtin
// integers, finite float64, and nested nil (JSON null). Raw bytes are opaque;
// use []byte("null") for a top-level JSON null or to preserve other JSON bytes.
func SerializeBody(body any) ([]byte, error) {
	switch v := body.(type) {
	case nil:
		return nil, nil
	case []byte:
		if len(v) > maxBodyBytes {
			return nil, errBodyLimit
		}
		return bytes.Clone(v), nil
	}
	var e bodyEncoder
	if err := e.value(body, 0); err != nil {
		return nil, err
	}
	return e.buf, nil
}

type bodyEncoder struct {
	buf   []byte
	nodes int
}

func (e *bodyEncoder) value(value any, depth int) error {
	e.nodes++
	if depth > maxBodyDepth || e.nodes > maxBodyNodes || len(e.buf) >= maxBodyBytes {
		return errBodyLimit
	}
	switch v := value.(type) {
	case nil:
		e.buf = append(e.buf, "null"...)
	case bool:
		e.buf = strconv.AppendBool(e.buf, v)
	case string:
		return e.quoted(v)
	case Object:
		if len(v) > maxBodyNodes-e.nodes {
			return errBodyLimit
		}
		seen := make(map[string]struct{})
		e.buf = append(e.buf, '{')
		for i, m := range v {
			if i > 0 {
				e.buf = append(e.buf, ',')
			}
			if err := e.quoted(m.Key); err != nil {
				return err
			}
			if _, ok := seen[m.Key]; ok {
				return errors.New("tuya: duplicate body object key")
			}
			seen[m.Key] = struct{}{}
			e.buf = append(e.buf, ':')
			if err := e.value(m.Value, depth+1); err != nil {
				return err
			}
		}
		e.buf = append(e.buf, '}')
	case []any:
		return encodeArray(e, v, depth)
	case []string:
		return encodeArray(e, v, depth)
	default:
		n, ok := number(v)
		if !ok {
			return errors.New("tuya: unsupported body value")
		}
		e.buf = append(e.buf, n...)
	}
	if len(e.buf) > maxBodyBytes {
		return errBodyLimit
	}
	return nil
}

func encodeArray[T any](e *bodyEncoder, values []T, depth int) error {
	if len(values) > maxBodyNodes-e.nodes {
		return errBodyLimit
	}
	e.buf = append(e.buf, '[')
	for i, v := range values {
		if i > 0 {
			e.buf = append(e.buf, ',')
		}
		if err := e.value(v, depth+1); err != nil {
			return err
		}
	}
	if len(e.buf) >= maxBodyBytes {
		return errBodyLimit
	}
	e.buf = append(e.buf, ']')
	return nil
}

func (e *bodyEncoder) quoted(s string) error {
	if len(s) > maxBodyBytes-len(e.buf)-2 {
		return errBodyLimit
	}
	if !utf8.ValidString(s) {
		return errors.New("tuya: invalid UTF-8 in body")
	}
	e.buf = append(e.buf, '"')
	const hex = "0123456789abcdef"
	for i := 0; i < len(s); i++ {
		if len(e.buf) >= maxBodyBytes {
			return errBodyLimit
		}
		c := s[i]
		switch c {
		case '"', '\\':
			e.buf = append(e.buf, '\\', c)
		case '\b':
			e.buf = append(e.buf, '\\', 'b')
		case '\f':
			e.buf = append(e.buf, '\\', 'f')
		case '\n':
			e.buf = append(e.buf, '\\', 'n')
		case '\r':
			e.buf = append(e.buf, '\\', 'r')
		case '\t':
			e.buf = append(e.buf, '\\', 't')
		default:
			if c < 0x20 {
				e.buf = append(e.buf, '\\', 'u', '0', '0', hex[c>>4], hex[c&15])
			} else {
				e.buf = append(e.buf, c)
			}
		}
	}
	if len(e.buf) >= maxBodyBytes {
		return errBodyLimit
	}
	e.buf = append(e.buf, '"')
	return nil
}

// number formats the supported numeric types for both Python str() and its
// compact JSON encoder. Python uses fixed notation for exponents -4 to 15
// and distinguishes float-valued integers (including negative zero).
func number(v any) (string, bool) {
	switch v := v.(type) {
	case int, int8, int16, int32, int64:
		return strconv.FormatInt(reflect.ValueOf(v).Int(), 10), true
	case uint, uint8, uint16, uint32, uint64:
		return strconv.FormatUint(reflect.ValueOf(v).Uint(), 10), true
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return "", false
		}
		s := strconv.FormatFloat(v, 'e', -1, 64)
		i := strings.LastIndexByte(s, 'e')
		exp, _ := strconv.Atoi(s[i+1:])
		if exp < -4 || exp >= 16 {
			return s, true
		}
		s = strconv.FormatFloat(v, 'f', -1, 64)
		if !strings.Contains(s, ".") {
			s += ".0"
		}
		return s, true
	default:
		return "", false
	}
}
