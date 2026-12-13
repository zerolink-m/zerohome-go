package listquery

// SwitchColumn classifies the pinned collection's sortable/searchable columns.
// Private fields and the parent/connection hierarchy are not queryable.
func SwitchColumn(field string) (numeric, allowed bool) {
	switch field {
	case "id", "enabled", "state", "added_at", "updated_at":
		return true, true
	case "name", "control_protocol":
		return false, true
	default:
		return false, false
	}
}

// ResolveSwitchSearch applies numeric equality coercion after authentication,
// matching the upstream dependency, which coerces only during statement build.
func ResolveSwitchSearch(terms []SearchTerm) *Error {
	for i := range terms {
		t := &terms[i]
		if numeric, _ := SwitchColumn(t.Field); numeric && !t.parseInteger() {
			return fieldError("066", invalidQuery, "search", "must be an integer for this column", map[string]any{
				"type": "int", "value": t.Value,
			})
		}
	}
	return nil
}

// SwitchSearchEcho returns upstream's canonical CSV form of the search values.
func SwitchSearchEcho(terms []SearchTerm) string {
	values := make([]string, len(terms))
	for i, term := range terms {
		values[i] = term.Value
	}
	return canonicalList(values)
}
