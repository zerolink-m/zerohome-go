package listquery

import (
	"strconv"
	"strings"
)

// SearchTerm is one simple comparison; every term is combined with AND.
type SearchTerm struct {
	Field, Method, Value string
	integer              *int64
}

// Integer returns the typed operand for equality against an integer column.
func (t SearchTerm) Integer() (int64, bool) {
	if t.integer == nil {
		return 0, false
	}
	return *t.integer, true
}

func (t *SearchTerm) parseInteger() bool {
	if (t.Method != "equals" && t.Method != "exactly") || t.Field == "ua" || t.Field == "ip" {
		return true
	}
	// Python int(value, 10) accepts whitespace, except the additional C0
	// separators recognized by str.strip() in pagination.
	n, ok := decimalInteger(strings.TrimFunc(t.Value, func(r rune) bool {
		return pythonSpace(r) && !(r >= 0x1c && r <= 0x1f)
	}))
	if !ok || !n.IsInt64() {
		return false
	}
	v := n.Int64()
	t.integer = &v
	return true
}

func (t SearchTerm) match(value any) bool {
	var actual string
	if t.Field == "ua" || t.Field == "ip" {
		str, ok := value.(string)
		if !ok {
			return false
		}
		actual = str
	} else {
		var n int64
		switch value := value.(type) {
		case int64:
			n = value
		case int:
			n = int64(value)
		case int32:
			n = int64(value)
		default:
			return false
		}
		if t.integer != nil {
			return n == *t.integer
		}
		actual = strconv.FormatInt(n, 10)
	}

	if t.Method == "equals" || t.Method == "exactly" {
		return actual == t.Value
	}
	// Match the reference SQLite LIKE behavior: only ASCII folds, and
	// %, _ and backslashes in the user's operand are literal characters.
	actual, expected := lowerASCII(actual), lowerASCII(t.Value)
	switch t.Method {
	case "include":
		return strings.Contains(actual, expected)
	case "starts":
		return strings.HasPrefix(actual, expected)
	case "ends":
		return strings.HasSuffix(actual, expected)
	case "exclude":
		return !strings.Contains(actual, expected)
	}
	return false
}

func lowerASCII(s string) string {
	for i := 0; i < len(s); i++ {
		if s[i] >= 'A' && s[i] <= 'Z' {
			out := []byte(s)
			for j := i; j < len(out); j++ {
				if out[j] >= 'A' && out[j] <= 'Z' {
					out[j] += 'a' - 'A'
				}
			}
			return string(out)
		}
	}
	return s
}
