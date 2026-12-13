package listquery

import (
	"fmt"
	"net/url"
	"slices"
	"strings"

	"github.com/zerolink-m/cursedapi-go/filtering"
)

var userColumns = []string{"added_at", "email", "id", "name", "role", "surname", "updated_at"}

// ParseUsers parses the legacy /v1/users dependency, which differs from the
// generated sessions contract: no advanced filter, and an omitted order applies
// ascending order to every supplied sort field while echoing just "asc".
func ParseUsers(params url.Values) (Query, *Error) {
	q := Query{Raw: make(map[string]string), echo: map[string]any{"order": "asc"}}
	for _, key := range []string{"limit", "offset", "sort_by", "order", "search", "search_column", "search_method", "expand", "filter"} {
		if values := params[key]; len(values) > 0 {
			q.Raw[key] = values[len(values)-1]
		}
	}
	if _, present := q.Raw["filter"]; present {
		return Query{}, fieldError("153", "Advanced filter is not supported by this endpoint", "filter", "function is not supported", nil)
	}
	if err := q.parsePage(); err != nil {
		return Query{}, err
	}
	if err := q.parseUserSort(); err != nil {
		return Query{}, err
	}
	if err := q.parseUserSearch(); err != nil {
		return Query{}, err
	}
	if _, present := q.Raw["expand"]; present {
		return Query{}, fieldError("351", "Expansion is not implemented on this endpoint", "expand", "function is not implemented", nil)
	}
	return q, nil
}

func (q *Query) parseUserSort() *Error {
	var fields []string
	if raw, present := q.Raw["sort_by"]; present {
		var err *Error
		fields, err = splitList(raw, "sort_by")
		if err != nil {
			return err
		}
		for _, field := range fields {
			if !slices.Contains(userColumns, field) {
				return fieldError("125", "Invalid sort field", "sort_by", "field is not sortable", map[string]any{
					"enum": slices.Clone(userColumns), "value": field,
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
	for i, field := range fields {
		q.Sort = append(q.Sort, filtering.SortTerm{Field: field, Desc: directions[i%len(directions)] == "desc"})
	}
	return nil
}

func (q *Query) parseUserSearch() *Error {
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
		if !slices.Contains(userColumns, value) {
			return fieldError("127", "Invalid search column", "search_column", "column is not searchable", map[string]any{
				"enum": slices.Clone(userColumns), "value": value,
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

// ResolveUserSearch runs after authentication, as the Python route does not
// coerce numeric equality operands until it applies the query to its statement.
func (q *Query) ResolveUserSearch() *Error {
	for i := range q.Search {
		t := &q.Search[i]
		switch t.Field {
		case "id", "added_at", "updated_at":
			if !t.parseInteger() {
				return fieldError("066", invalidQuery, "search", "must be an integer for this column", map[string]any{
					"type": "int", "value": t.Value,
				})
			}
		}
	}
	return nil
}
