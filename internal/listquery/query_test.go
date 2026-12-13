package listquery

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"testing"

	"github.com/zerolink-m/cursedapi-go/filtering"
)

func parse(t *testing.T, values url.Values) Query {
	t.Helper()
	q, err := ParseSessions(values)
	if err != nil {
		t.Fatalf("ParseSessions(%v): %+v", values, err)
	}
	return q
}

func TestSessionQueryDefaults(t *testing.T) {
	q := parse(t, url.Values{"fields": {"token_hash"}, "other": {"ignored"}})
	if len(q.Sort) > 0 || q.HasFilter() || !q.Match(nil) {
		t.Fatalf("unexpected default query: %+v", q)
	}
	want := map[string]any{
		"total": 17, "limit": 25, "offset": 0, "order": "asc", "sort_by": nil,
		"search": nil, "search_column": nil, "search_method": nil, "filter": nil,
	}
	if got := q.Settings(17); !reflect.DeepEqual(got, want) {
		t.Fatalf("settings = %#v; want %#v", got, want)
	}
}

func TestSessionQuerySettingsAndEffectiveSort(t *testing.T) {
	q := parse(t, url.Values{
		"limit": {"bad first value", " +２_５ "}, "offset": {"002"},
		"sort_by": {`"last_seen",'ua'`}, "order": {`"DESC"`},
		"search": {`"a,b",'it''s',"plain",'a"b'`}, "search_column": {`"ua"`},
	})
	want := map[string]any{
		"total": 9, "limit": 25, "offset": 2, "order": "desc,desc", "sort_by": "last_seen,ua",
		"search": `'a,b','it''s',plain,'a"b'`, "search_column": "ua,ua,ua,ua",
		"search_method": "include,include,include,include", "filter": nil,
	}
	if got := q.Settings(9); !reflect.DeepEqual(got, want) {
		t.Fatalf("settings = %#v; want %#v", got, want)
	}
	if got := q.Raw; got["search"] != `"a,b",'it''s',"plain",'a"b'` || got["limit"] != " +２_５ " {
		t.Fatalf("raw params lost: %#v", got)
	}
	if want := []filtering.SortTerm{{Field: "last_seen", Desc: true}, {Field: "ua", Desc: true}}; !reflect.DeepEqual(q.Sort, want) {
		t.Fatalf("sort = %#v; want %#v", q.Sort, want)
	}

	implicit := parse(t, url.Values{"sort_by": {"ua,last_seen"}})
	if want := []filtering.SortTerm{{Field: "ua"}}; !reflect.DeepEqual(implicit.Sort, want) || implicit.Settings(1)["order"] != "asc" {
		t.Fatalf("implicit order changed: %+v; settings = %#v", implicit.Sort, implicit.Settings(1))
	}
	explicit := parse(t, url.Values{"sort_by": {"ua,last_seen"}, "order": {"DESC,asc"}})
	if want := []filtering.SortTerm{{Field: "ua", Desc: true}, {Field: "last_seen"}}; !reflect.DeepEqual(explicit.Sort, want) {
		t.Fatalf("explicit sort = %#v; want %#v", explicit.Sort, want)
	}
	noSort := parse(t, url.Values{"order": {"DESC"}})
	if len(noSort.Sort) != 0 || noSort.Settings(1)["order"] != "desc" {
		t.Fatalf("order without a sort should not change effective sort: %+v", noSort)
	}
}

func TestSessionQuerySearchAndFilter(t *testing.T) {
	filter := encode("(last_seen BETWEEN 10 AND 20 OR id IN [3, 5]) AND NOT uid NOT IN [7]")
	q := parse(t, url.Values{
		"filter": {filter}, "search": {`+００7,Ab,%_\,Z,needle`},
		"search_column": {"uid,ua,ua,ua,ua"}, "search_method": {"exactly,starts,include,ends,exclude"},
	})
	if value, ok := q.Search[0].Integer(); !ok || value != 7 {
		t.Fatalf("unexpected normalized int search value: %v, %v", value, ok)
	}
	if !q.HasFilter() || q.Settings(1)["filter"] != filter {
		t.Fatalf("filter missing from query: %+v", q.Settings(1))
	}
	for _, tc := range []struct {
		name          string
		uid, id, seen int64
		ua            string
		want          bool
	}{
		{"range", 7, 1, 15, `ab %_\ z`, true},
		{"in", 7, 3, 99, `ab %_\ z`, true},
		{"filter no match", 7, 1, 99, `ab %_\ z`, false},
		{"filter excludes different user", 8, 3, 15, `ab %_\ z`, false},
		{"patterns literal", 7, 3, 15, `ab xx\ z`, false},
		{"not like", 7, 3, 15, `ab %_\ NEEDLE z`, false},
		{"not prefix", 7, 3, 15, `z ab %_\ z`, false},
		{"not suffix", 7, 3, 15, `ab %_\ x`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := map[string]any{"uid": tc.uid, "id": tc.id, "last_seen": tc.seen, "ua": tc.ua}
			if got := q.Match(row); got != tc.want {
				t.Fatalf("Match(%v) = %v; want %v", row, got, tc.want)
			}
		})
	}
	q = parse(t, url.Values{"search": {"Beta"}, "search_column": {"ua"}, "search_method": {"equals"}})
	if q.Match(map[string]any{"ua": "beta"}) || !q.Match(map[string]any{"ua": "Beta"}) {
		t.Fatal("text equality must be exact for the reference SQLite backend")
	}
	q = parse(t, url.Values{"search": {"23"}, "search_column": {"id"}})
	if !q.Match(map[string]any{"id": 1234}) || q.Match(map[string]any{"id": 1432}) {
		t.Fatal("integer substring search must use decimal representation")
	}
}

func encode(expr string) string { return base64.RawURLEncoding.EncodeToString([]byte(expr)) }

func TestSessionQueryFailures(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		params               url.Values
		code, message, field string
		status               int
		detail               map[string]any
	}{
		{"invalid limit", url.Values{"limit": {"2.5"}}, "129", "Invalid limit or offset value", "limit", 400,
			map[string]any{"error": "must be an integer", "type": "int", "actual_type": "string", "value": "2.5"}},
		{"max limit", url.Values{"limit": {"0256"}}, "158", "Limit is above the maximum", "limit", 400,
			map[string]any{"error": "above maximum", "type": "int", "max": 255, "value": 256}},
		{"min limit", url.Values{"limit": {"0"}}, "129", "Invalid limit or offset value", "limit", 400,
			map[string]any{"error": "must be at least 1", "type": "int", "min": 1, "max": 255, "value": 0}},
		{"negative offset", url.Values{"offset": {"-3"}}, "129", "Invalid limit or offset value", "offset", 400,
			map[string]any{"error": "must be 0 or more", "type": "int", "min": 0, "value": -3}},
		{"only searchable sort fields", url.Values{"sort_by": {"token_hash"}}, "125", "Invalid sort field", "sort_by", 400,
			map[string]any{"error": "field is not sortable", "enum": sessionColumns, "value": "token_hash"}},
		{"order count", url.Values{"order": {"asc,desc"}, "sort_by": {"id"}}, "066", invalidQuery, "order", 400,
			map[string]any{"error": "must have one value or one per sort_by column", "actual_length": 2, "value": "asc,desc"}},
		{"order value", url.Values{"order": {"descending"}}, "066", invalidQuery, "order", 400,
			map[string]any{"error": "invalid direction", "enum": orderDirections, "value": "descending"}},
		{"empty sort position", url.Values{"sort_by": {"id,"}}, "297", "A multi search list contains an empty position", "sort_by", 422,
			map[string]any{"error": "empty position in list", "value": "id,"}},
		{"unterminated quotes", url.Values{"search": {`a,'x`}, "search_column": {"ua"}}, "066", invalidQuery, "search", 400,
			map[string]any{"error": "unterminated quote", "value": `a,'x`}},
		{"partial quotes", url.Values{"search": {`a"b`}, "search_column": {"ua"}}, "066", invalidQuery, "search", 400,
			map[string]any{"error": "quotes are only allowed around a whole value", "value": `a"b`}},
		{"after quotes", url.Values{"search": {`"x" y`}, "search_column": {"ua"}}, "066", invalidQuery, "search", 400,
			map[string]any{"error": "unexpected characters after closing quote", "value": `"x" y`}},
		{"missing search column", url.Values{"search": {"a"}}, "066", "search and search_column must be passed together", "search_column", 400,
			map[string]any{"error": "is required with the other", "required": true}},
		{"search column allowlist", url.Values{"search_column": {"token_hash"}, "search": {"test"}}, "127", "Invalid search column", "search_column", 400,
			map[string]any{"error": "column is not searchable", "enum": sessionColumns, "value": "token_hash"}},
		{"search method allowlist", url.Values{"search": {"foo,bar"}, "search_column": {"ua"}, "search_method": {"equals,or"}}, "066", "Invalid search method", "search_method", 400,
			map[string]any{"error": "unknown method", "enum": searchMethods, "value": "or"}},
		{"search count", url.Values{"search": {"foo"}, "search_column": {"ua,ip"}}, "300", "Search values, columns and methods have different lengths", "search_column", 422,
			map[string]any{"error": "2 columns", "actual_length": 2}},
		{"search integer range", url.Values{"search": {"9223372036854775808"}, "search_column": {"id"}, "search_method": {"equals"}}, "066", invalidQuery + ".", "search", 400,
			map[string]any{"error": "Value is incompatible with the search field type"}},
		{"expand first", url.Values{"expand": {""}, "filter": {"???"}}, "351", "Expansion is not implemented on this endpoint", "expand", 501,
			map[string]any{"error": "function is not implemented"}},
		{"duplicate filter", url.Values{"filter": {encode("id < 7"), encode("uid == 7")}}, "066", invalidQuery, "filter", 400,
			map[string]any{"error": "supply this parameter only once"}},
		{"pad rejected", url.Values{"filter": {encode("id == 1") + "="}}, "066", invalidQuery + ".", "filter", 400,
			map[string]any{"error": "Expected unpadded Base64url"}},
		{"filter secret field", url.Values{"filter": {encode("token_hash IS NULL")}}, "066", invalidQuery + ".", "filter", 400,
			map[string]any{"error": "Unknown or unavailable filter field"}},
		{"filter disallowed operator", url.Values{"filter": {encode("id IS NULL")}}, "066", invalidQuery + ".", "filter", 400,
			map[string]any{"error": "Operator is unavailable for this filter field"}},
		{"filter depth limit", url.Values{"filter": {encode(strings.Repeat("NOT ", 9) + "id == 1")}}, "066", invalidQuery + ".", "filter", 400,
			map[string]any{"error": "Filter exceeds the nesting limit"}},
		{"partial unsupported", url.Values{"partial_allowed": {"true"}}, "153", "Partial execution requires a bulk route.", "", 400, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseSessions(tc.params)
			if err == nil {
				t.Fatal("expected error")
			}
			if err.Code != tc.code || err.Status != tc.status || err.Message != tc.message || !reflect.DeepEqual(err.Query[tc.field], tc.detail) && tc.detail != nil {
				t.Fatalf("error = %+v, details = %#v", *err, err.Query)
			}
			if tc.field == "" && err.Query != nil {
				t.Fatalf("unexpected query error details: %#v", err.Query)
			}
		})
	}
}

func TestSessionQueryLargeLimitNumericEcho(t *testing.T) {
	const n = "9000000000000000000000000"
	_, err := ParseSessions(url.Values{"limit": {n}})
	if err == nil || err.Code != "158" || err.Status != http.StatusBadRequest {
		t.Fatalf("large-limit error = %+v", err)
	}
	data, marshalErr := json.Marshal(err.Query)
	if marshalErr != nil || !strings.Contains(string(data), `"value":`+n) {
		t.Fatalf("large-limit details = %s; marshal error = %v", data, marshalErr)
	}
}

func TestSessionFilterCanonicalEcho(t *testing.T) {
	canonical := encode("id == 1")
	// In the final Base64url character only the high two bits are meaningful.
	noncanonical := canonical[:len(canonical)-1] + "R"
	if noncanonical == canonical {
		t.Fatal("test expression must have a noncanonical encoding")
	}
	q := parse(t, url.Values{"filter": {noncanonical}})
	if q.Raw["filter"] != noncanonical || q.Settings(1)["filter"] != canonical {
		t.Fatalf("unexpected filter echo; raw = %v, settings = %v", q.Raw, q.Settings(1))
	}
}
