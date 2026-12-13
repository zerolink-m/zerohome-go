// Package listquery implements the ZeroHome session collection's query contract.
package listquery

import (
	"fmt"
	"math/big"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/zerolink-m/cursedapi-go/filtering"
)

const (
	DefaultLimit = 25
	MaxLimit     = 255
)

var (
	sessionColumns  = []string{"added_at", "id", "ip", "last_login", "last_seen", "ua", "uid", "updated_at"}
	searchMethods   = []string{"equals", "exactly", "include", "starts", "ends", "exclude"}
	orderDirections = []string{"asc", "desc"}
	sessionFilters  = func() map[string]filtering.FilterField {
		fields := make(map[string]filtering.FilterField)
		for _, name := range sessionColumns {
			if name != "ua" && name != "ip" {
				fields[name] = filtering.FilterField{Type: "int", Operators: []string{
					"==", "!=", "<", "<=", ">", ">=", "IN", "NOT IN", "BETWEEN", "NOT BETWEEN",
				}}
			}
		}
		return fields
	}()
)

// SessionFilterSchema returns the advanced filter contract for schema discovery.
func SessionFilterSchema() (map[string]any, error) {
	return filtering.FilterSchema(sessionFilters, filtering.FilterLimits{})
}

// Error carries the application code, HTTP status, message, and optional query
// field errors that belong in the ZeroHome error envelope.
type Error struct {
	Code, Message string
	Status        int
	Query         map[string]any
}

func (e *Error) Error() string { return e.Message }

const invalidQuery = "Invalid query parameters"

func queryError(code, message string, query map[string]any) *Error {
	status := http.StatusBadRequest
	switch code {
	case "297", "300":
		status = http.StatusUnprocessableEntity
	case "351":
		status = http.StatusNotImplemented
	}
	return &Error{Code: code, Status: status, Message: message, Query: query}
}

func fieldError(code, message, field, reason string, meta map[string]any) *Error {
	if meta == nil {
		meta = make(map[string]any, 1)
	}
	meta["error"] = reason
	return queryError(code, message, map[string]any{field: meta})
}

// Query holds the parsed options. Sort contains the explicit sort terms to apply
// before the session backend's implicit id ASC tie breaker. Raw retains the last
// supplied value of each recognized parameter before normalization.
type Query struct {
	Limit, Offset int
	Sort          []filtering.SortTerm
	Search        []SearchTerm
	Raw           map[string]string

	echo   map[string]any
	filter *filtering.Query
}

// Settings returns the collection settings, with total counted after applying
// search and filter, but before paging. Omitted echoes are JSON null.
func (q Query) Settings(total int) map[string]any {
	return map[string]any{
		"total": total, "limit": q.Limit, "offset": q.Offset,
		"sort_by": q.echo["sort_by"], "order": q.echo["order"],
		"search": q.echo["search"], "search_column": q.echo["search_column"],
		"search_method": q.echo["search_method"], "filter": q.echo["filter"],
	}
}

// HasFilter reports whether an advanced filter was supplied.
func (q Query) HasFilter() bool { return q.filter != nil }

// MatchFilter evaluates just the advanced filter, useful if the backend already
// applied simple search. The caller must enforce parent and authorization scope.
func (q Query) MatchFilter(row map[string]any) bool { return q.filter == nil || q.filter.Match(row) }

// Match reports whether both simple search and advanced filtering accept row.
func (q Query) Match(row map[string]any) bool {
	for _, term := range q.Search {
		if !term.match(row[term.Field]) {
			return false
		}
	}
	return q.MatchFilter(row)
}

// ParseSessions parses decoded query values for GET /v1/users/{user_id}/sessions.
// As with Starlette, duplicate legacy parameters use the last value. The
// advanced filter, unlike the legacy parameters, rejects duplicate values.
func ParseSessions(params url.Values) (Query, *Error) {
	q := Query{Raw: make(map[string]string), echo: map[string]any{"order": "asc"}}
	for _, key := range []string{"limit", "offset", "sort_by", "order", "search", "search_column", "search_method", "expand", "filter", "partial_allowed"} {
		if values := params[key]; len(values) != 0 {
			q.Raw[key] = values[len(values)-1]
		}
	}
	if err := q.parsePage(); err != nil {
		return Query{}, err
	}
	if err := q.parseSort(); err != nil {
		return Query{}, err
	}
	if err := q.parseSearch(); err != nil {
		return Query{}, err
	}
	if _, present := q.Raw["expand"]; present {
		return Query{}, fieldError("351", "Expansion is not implemented on this endpoint", "expand", "function is not implemented", nil)
	}
	if raw, present := q.Raw["filter"]; present {
		if len(params["filter"]) != 1 {
			return Query{}, fieldError("066", invalidQuery, "filter", "supply this parameter only once", nil)
		}
		// The pinned library exposes its filter parser through Parse and its
		// resulting predicate through Match. Legacy params need ZeroHome rules.
		filter, err := filtering.Parse("1.2", url.Values{"filter": {raw}}, filtering.Config{FilterFields: sessionFilters})
		if err != nil {
			return Query{}, fieldError("066", invalidQuery+".", "filter", err.Error(), nil)
		}
		q.filter = &filter
		q.echo["filter"] = filter.Settings(0)["filter"]
	}
	if raw, present := q.Raw["partial_allowed"]; present {
		if len(params["partial_allowed"]) != 1 || (raw != "true" && raw != "false") {
			return Query{}, queryError("066", "partial_allowed must be true or false.", nil)
		}
		if raw == "true" {
			return Query{}, queryError("153", "Partial execution requires a bulk route.", nil)
		}
	}
	for i := range q.Search {
		if !q.Search[i].parseInteger() {
			return Query{}, fieldError("066", invalidQuery+".", "search", "Value is incompatible with the search field type", nil)
		}
	}
	return q, nil
}

func (q *Query) parsePage() *Error {
	const pageMessage = "Invalid limit or offset value"
	pageValue := func(key string, fallback int64) (*big.Int, *Error) {
		raw, present := q.Raw[key]
		if !present {
			return big.NewInt(fallback), nil
		}
		if value, ok := decimalInteger(strings.TrimFunc(raw, pythonSpace)); ok {
			return value, nil
		}
		return nil, fieldError("129", pageMessage, key, "must be an integer", map[string]any{
			"type": "int", "actual_type": "string", "value": raw,
		})
	}
	limit, err := pageValue("limit", DefaultLimit)
	if err != nil {
		return err
	}
	offset, err := pageValue("offset", 0)
	if err != nil {
		return err
	}
	if limit.Cmp(big.NewInt(MaxLimit)) > 0 {
		return fieldError("158", "Limit is above the maximum", "limit", "above maximum", map[string]any{
			"type": "int", "max": MaxLimit, "value": jsonInteger(limit),
		})
	}
	if limit.Sign() <= 0 {
		return fieldError("129", pageMessage, "limit", "must be at least 1", map[string]any{
			"type": "int", "min": 1, "max": MaxLimit, "value": jsonInteger(limit),
		})
	}
	if offset.Sign() < 0 {
		return fieldError("129", pageMessage, "offset", "must be 0 or more", map[string]any{
			"type": "int", "min": 0, "value": jsonInteger(offset),
		})
	}
	if offset.Cmp(big.NewInt(int64(^uint(0)>>1))) > 0 {
		return fieldError("129", pageMessage, "offset", "above maximum", map[string]any{
			"type": "int", "value": jsonInteger(offset),
		})
	}
	q.Limit, q.Offset = int(limit.Int64()), int(offset.Int64())
	return nil
}

func jsonInteger(n *big.Int) any {
	if n.IsInt64() && (strconv.IntSize == 64 || n.Int64() == int64(int(n.Int64()))) {
		return int(n.Int64())
	}
	return n
}

// ParsePythonDecimal parses a decimal integer as Python's int() does, without
// narrowing it to a machine integer. Whitespace at the edges is ignored.
func ParsePythonDecimal(s string) (*big.Int, bool) {
	return decimalInteger(strings.TrimFunc(s, pythonSpace))
}

// int() accepts a sign, Unicode decimal digits and underscores between digits.
// The digit bound matches CPython's default decimal conversion limit.
func decimalInteger(s string) (*big.Int, bool) {
	var normalized strings.Builder
	if len(s) > 0 && (s[0] == '+' || s[0] == '-') {
		normalized.WriteByte(s[0])
		s = s[1:]
	}
	digits := 0
	needDigit := true
	for _, r := range s {
		if r == '_' && !needDigit {
			needDigit = true
			continue
		}
		ch, ok := digit(r)
		if !ok || digits == 4300 {
			return nil, false
		}
		normalized.WriteByte(ch)
		digits++
		needDigit = false
	}
	if needDigit {
		return nil, false
	}
	return new(big.Int).SetString(normalized.String(), 10)
}

func digit(r rune) (byte, bool) {
	if r < 128 {
		return byte(r), r >= '0' && r <= '9'
	}
	for _, interval := range unicode.Digit.R16 {
		if r >= rune(interval.Lo) && r <= rune(interval.Hi) && (r-rune(interval.Lo))%rune(interval.Stride) == 0 {
			return '0' + byte((r-rune(interval.Lo))/rune(interval.Stride)%10), true
		}
	}
	for _, interval := range unicode.Digit.R32 {
		if r >= rune(interval.Lo) && r <= rune(interval.Hi) && (r-rune(interval.Lo))%rune(interval.Stride) == 0 {
			return '0' + byte((r-rune(interval.Lo))/rune(interval.Stride)%10), true
		}
	}
	return 0, false
}

func pythonSpace(r rune) bool { return unicode.IsSpace(r) || (r >= 0x1c && r <= 0x1f) }

func (q *Query) parseSort() *Error {
	var fields []string
	if raw, present := q.Raw["sort_by"]; present {
		var err *Error
		fields, err = splitList(raw, "sort_by")
		if err != nil {
			return err
		}
		for _, field := range fields {
			if !slices.Contains(sessionColumns, field) {
				return fieldError("125", "Invalid sort field", "sort_by", "field is not sortable", map[string]any{
					"enum": slices.Clone(sessionColumns), "value": field,
				})
			}
		}
		q.echo["sort_by"] = strings.Join(fields, ",")
	}
	directions := []string{"asc"}
	if raw, present := q.Raw["order"]; present {
		var err *Error
		directions, err = splitList(raw, "order")
		if err != nil {
			return err
		}
		for i, token := range directions {
			directions[i] = strings.ToLower(token)
			if !slices.Contains(orderDirections, directions[i]) {
				return fieldError("066", invalidQuery, "order", "invalid direction", map[string]any{
					"enum": slices.Clone(orderDirections), "value": token,
				})
			}
		}
		if len(directions) == 1 && len(fields) > 0 {
			directions = slices.Repeat(directions, len(fields))
		}
		if len(directions) > 1 && len(directions) != len(fields) {
			return fieldError("066", invalidQuery, "order", "must have one value or one per sort_by column", map[string]any{
				"actual_length": len(directions), "value": raw,
			})
		}
	}
	q.echo["order"] = strings.Join(directions, ",")
	// The generated Python profile zips sort_by with order. Its omitted order
	// stays a single asc; only explicitly supplied directions are broadcast.
	for i := 0; i < min(len(fields), len(directions)); i++ {
		q.Sort = append(q.Sort, filtering.SortTerm{Field: fields[i], Desc: directions[i] == "desc"})
	}
	return nil
}

func (q *Query) parseSearch() *Error {
	search, hasSearch := q.Raw["search"]
	column, hasColumn := q.Raw["search_column"]
	method, hasMethod := q.Raw["search_method"]
	if !hasSearch && !hasColumn && !hasMethod {
		return nil
	}
	if !hasSearch || !hasColumn {
		field := "search_column"
		if !hasSearch {
			field = "search"
		}
		return fieldError("066", "search and search_column must be passed together", field, "is required with the other", map[string]any{"required": true})
	}
	values, err := splitList(search, "search")
	if err != nil {
		return err
	}
	columns, err := splitList(column, "search_column")
	if err != nil {
		return err
	}
	methods := []string{"include"}
	if hasMethod {
		methods, err = splitList(method, "search_method")
		if err != nil {
			return err
		}
	}
	for _, value := range methods {
		if !slices.Contains(searchMethods, value) {
			return fieldError("066", "Invalid search method", "search_method", "unknown method", map[string]any{
				"enum": slices.Clone(searchMethods), "value": value,
			})
		}
	}
	for _, value := range columns {
		if !slices.Contains(sessionColumns, value) {
			return fieldError("127", "Invalid search column", "search_column", "column is not searchable", map[string]any{
				"enum": slices.Clone(sessionColumns), "value": value,
			})
		}
	}
	n := len(values)
	if len(columns) == 1 {
		columns = slices.Repeat(columns, n)
	}
	if len(methods) == 1 {
		methods = slices.Repeat(methods, n)
	}
	if len(columns) != n || len(methods) != n {
		return queryError("300", "Search values, columns and methods have different lengths", map[string]any{
			"search":        map[string]any{"error": fmt.Sprintf("%d values", n), "actual_length": n},
			"search_column": map[string]any{"error": fmt.Sprintf("%d columns", len(columns)), "actual_length": len(columns)},
			"search_method": map[string]any{"error": fmt.Sprintf("%d comparisons", len(methods)), "actual_length": len(methods)},
		})
	}
	q.echo["search"] = canonicalList(values)
	q.echo["search_column"] = strings.Join(columns, ",")
	q.echo["search_method"] = strings.Join(methods, ",")
	for i, value := range values {
		q.Search = append(q.Search, SearchTerm{Field: columns[i], Method: methods[i], Value: value})
	}
	return nil
}

func canonicalList(values []string) string {
	var b strings.Builder
	for i, value := range values {
		if i > 0 {
			b.WriteByte(',')
		}
		if strings.ContainsAny(value, `,'"`) {
			b.WriteByte('\'')
			b.WriteString(strings.ReplaceAll(value, "'", "''"))
			b.WriteByte('\'')
		} else {
			b.WriteString(value)
		}
	}
	return b.String()
}

func splitList(raw, field string) ([]string, *Error) {
	var values []string
	invalid := func(message string) *Error {
		return fieldError("066", invalidQuery, field, message, map[string]any{"value": raw})
	}
	for rest := raw; ; rest = rest[1:] {
		var value string
		if len(rest) > 0 && (rest[0] == '\'' || rest[0] == '"') {
			quote := rest[0]
			rest = rest[1:]
			var b strings.Builder
			for {
				end := strings.IndexByte(rest, quote)
				if end < 0 {
					return nil, invalid("unterminated quote")
				}
				b.WriteString(rest[:end])
				rest = rest[end+1:]
				if len(rest) == 0 || rest[0] != quote {
					break
				}
				b.WriteByte(quote)
				rest = rest[1:]
			}
			if len(rest) != 0 && rest[0] != ',' {
				return nil, invalid("unexpected characters after closing quote")
			}
			value = b.String()
		} else {
			end := strings.IndexByte(rest, ',')
			if end < 0 {
				end = len(rest)
			}
			value, rest = rest[:end], rest[end:]
			if strings.ContainsAny(value, `'"`) {
				return nil, invalid("quotes are only allowed around a whole value")
			}
		}
		if value == "" {
			return nil, fieldError("297", "A multi search list contains an empty position", field, "empty position in list", map[string]any{"value": raw})
		}
		values = append(values, value)
		if rest == "" {
			return values, nil
		}
	}
}
