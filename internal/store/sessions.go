package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/listquery"
)

const (
	DefaultSessionLimit = 25
	MaxSessionLimit     = 255
)

// Session is the public session record; the bearer digest is never selected
// when listing sessions. Timestamps are Unix seconds.
type Session struct {
	ID        int64  `json:"id"`
	UID       int64  `json:"uid"`
	UA        string `json:"ua"`
	IP        string `json:"ip"`
	LastLogin int64  `json:"last_login"`
	LastSeen  int64  `json:"last_seen"`
	AddedAt   int64  `json:"added_at"`
	UpdatedAt int64  `json:"updated_at"`
}

// SessionQuery contains parsed list options. Limit zero means the default
// limit. SortBy and Order are comma-separated; one direction applies to all
// columns. Filters and Search predicates are ANDed.
type SessionQuery struct {
	Limit, Offset int
	SortBy, Order string
	Filters       []SessionFilter
	Search        []SessionSearch
}

// SessionFilter represents a comparison of an ID or timestamp. Op is ==, !=,
// <, <=, >, >=, IN, NOT IN, BETWEEN, or NOT BETWEEN.
type SessionFilter struct {
	Field, Op string
	Values    []int64
}

// SessionSearch compares a public column. Methods are include (the default),
// exclude, starts, ends, equals, and exactly. Pattern characters are literal.
type SessionSearch struct {
	Field, Method, Value string
}

// ListSessions removes expired rows for the requested user and returns a page
// of live sessions and the filtered total before pagination. Pass only a
// trusted Principal, such as the result of Authenticate.
func (s Store) ListSessions(ctx context.Context, p Principal, userID int64, q SessionQuery, now time.Time) ([]Session, int64, error) {
	if p.UserID <= 0 || (p.Role != "admin" && p.UserID != userID) {
		return nil, 0, ErrForbidden
	}

	cutoff := idleCutoff(now)
	where, order, args, limit, err := q.build(userID, cutoff)
	if err != nil {
		return nil, 0, err
	}
	return s.listSessionPage(ctx, userID, cutoff, where, order, args, limit, q.Offset, nil)
}

// ListParsedSessions is the session collection backend for a listquery.Query.
// As with ListSessions, p must be a trusted Principal.
func (s Store) ListParsedSessions(ctx context.Context, p Principal, userID int64, q listquery.Query, now time.Time) ([]Session, int64, error) {
	if p.UserID <= 0 || (p.Role != "admin" && p.UserID != userID) {
		return nil, 0, ErrForbidden
	}
	cutoff := idleCutoff(now)
	where, order, args, limit, err := buildParsedSessionQuery(userID, cutoff, q)
	if err != nil {
		return nil, 0, err
	}
	var match func(Session) bool
	if q.HasFilter() {
		// The pinned filter library exposes a predicate, not an AST. Reuse
		// the numeric row map; these are the only filterable columns.
		row := make(map[string]any, 6)
		match = func(s Session) bool {
			row["id"], row["uid"] = s.ID, s.UID
			row["last_login"], row["last_seen"] = s.LastLogin, s.LastSeen
			row["added_at"], row["updated_at"] = s.AddedAt, s.UpdatedAt
			return q.MatchFilter(row)
		}
	}
	return s.listSessionPage(ctx, userID, cutoff, where, order, args, limit, q.Offset, match)
}

const sessionScope = ` WHERE uid = ? AND last_seen > ?`
const sessionColumns = `id, uid, ua, ip, last_login, last_seen, added_at, updated_at`

func (s Store) listSessionPage(ctx context.Context, userID, cutoff int64, where, order string, args []any, limit, offset int, match func(Session) bool) ([]Session, int64, error) {
	if s.DB == nil {
		return nil, 0, ErrNoDB
	}

	// Keep the filtered count and page on the same consistent snapshot.
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, 0, fmt.Errorf("begin session list: %w", err)
	}
	defer tx.Rollback()

	var exists int
	err = tx.QueryRowContext(ctx, `SELECT 1 FROM users WHERE id = ?`, userID).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, 0, ErrUserNotFound
	}
	if err != nil {
		return nil, 0, fmt.Errorf("check session owner: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM sessions WHERE uid = ? AND last_seen <= ?`, userID, cutoff); err != nil {
		return nil, 0, fmt.Errorf("remove expired sessions: %w", err)
	}

	var total int64
	out := make([]Session, 0)
	stmt := `SELECT ` + sessionColumns + ` FROM sessions` + where + order
	if match == nil {
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM sessions`+where, args...).Scan(&total); err != nil {
			return nil, 0, fmt.Errorf("count sessions: %w", err)
		}
		if int64(offset) < total {
			err = readSessionRows(ctx, tx, stmt+` LIMIT ? OFFSET ?`, append(args, limit, offset), func(row Session) {
				out = append(out, row)
			})
		}
	} else {
		// Stream only scoped, live, SQL-search-matching rows. An SQL LIMIT
		// here would truncate the candidate set before evaluating the filter.
		// Keep counting after the page fills, without retaining more rows.
		err = readSessionRows(ctx, tx, stmt, args, func(row Session) {
			if match(row) {
				if total >= int64(offset) && len(out) < limit {
					out = append(out, row)
				}
				total++
			}
		})
	}
	if err != nil {
		return nil, 0, err
	}
	if err := tx.Commit(); err != nil {
		return nil, 0, fmt.Errorf("commit session list: %w", err)
	}
	return out, total, nil
}

func readSessionRows(ctx context.Context, tx *sql.Tx, stmt string, args []any, visit func(Session)) error {
	rows, err := tx.QueryContext(ctx, stmt, args...)
	if err != nil {
		return fmt.Errorf("query session page: %w", err)
	}
	defer rows.Close()
	var row Session
	for rows.Next() {
		if err := rows.Scan(&row.ID, &row.UID, &row.UA, &row.IP, &row.LastLogin, &row.LastSeen, &row.AddedAt, &row.UpdatedAt); err != nil {
			return fmt.Errorf("scan session: %w", err)
		}
		visit(row)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read session page: %w", err)
	}
	return nil
}

func buildParsedSessionQuery(userID, cutoff int64, q listquery.Query) (where, order string, args []any, limit int, err error) {
	limit, err = sessionLimit(q.Limit, q.Offset)
	if err != nil {
		return "", "", nil, 0, err
	}

	terms := make([]string, 0, len(q.Sort)+1)
	for _, term := range q.Sort {
		column, _ := sessionColumn(term.Field)
		if column == "" {
			return "", "", nil, 0, ErrInvalidSort
		}
		if term.Desc {
			terms = append(terms, column+" DESC")
		} else {
			terms = append(terms, column+" ASC")
		}
	}
	terms = append(terms, "id ASC")
	order = " ORDER BY " + strings.Join(terms, ", ")

	var b strings.Builder
	b.WriteString(sessionScope)
	args = []any{userID, cutoff}
	for _, term := range q.Search {
		column, numeric := sessionColumn(term.Field)
		if column == "" || term.Value == "" {
			return "", "", nil, 0, ErrInvalidSearch
		}
		var predicate string
		var value any = term.Value
		switch term.Method {
		case "equals", "exactly":
			if numeric {
				var ok bool
				value, ok = term.Integer()
				if !ok {
					return "", "", nil, 0, ErrInvalidSearch
				}
			}
			predicate = column + " = ?"
		case "include", "exclude", "starts", "ends":
			predicate, value = sessionLike(column, numeric, term.Method, term.Value)
		default:
			return "", "", nil, 0, ErrInvalidSearch
		}
		b.WriteString(" AND " + predicate)
		args = append(args, value)
	}
	return b.String(), order, args, limit, nil
}

// sessionColumn is the SQL identifier allowlist shared by sort and search.
func sessionColumn(field string) (column string, numeric bool) {
	switch field {
	case "id", "uid", "last_login", "last_seen", "added_at", "updated_at":
		return field, true
	case "ua", "ip":
		return field, false
	default:
		return "", false
	}
}

func sessionLimit(limit, offset int) (int, error) {
	switch {
	case limit < 0 || offset < 0:
		return 0, ErrInvalidPage
	case limit > MaxSessionLimit:
		return 0, ErrLimitTooLarge
	case limit == 0:
		return DefaultSessionLimit, nil
	default:
		return limit, nil
	}
}

func (q SessionQuery) build(userID, cutoff int64) (where, order string, args []any, limit int, err error) {
	limit, err = sessionLimit(q.Limit, q.Offset)
	if err != nil {
		return "", "", nil, 0, err
	}

	order, err = sessionOrder(q.SortBy, q.Order)
	if err != nil {
		return "", "", nil, 0, err
	}

	const maxPredicates = 255
	if len(q.Filters) > maxPredicates {
		return "", "", nil, 0, ErrInvalidFilter
	}
	if len(q.Search) > maxPredicates {
		return "", "", nil, 0, ErrInvalidSearch
	}
	var b strings.Builder
	b.WriteString(sessionScope)
	args = []any{userID, cutoff}
	for _, f := range q.Filters {
		predicate, err := f.predicate()
		if err != nil {
			return "", "", nil, 0, err
		}
		b.WriteString(" AND " + predicate)
		for _, v := range f.Values {
			args = append(args, v)
		}
	}
	for _, search := range q.Search {
		predicate, value, err := search.predicate()
		if err != nil {
			return "", "", nil, 0, err
		}
		b.WriteString(" AND " + predicate)
		args = append(args, value)
	}
	return b.String(), order, args, limit, nil
}

func sessionOrder(sortBy, order string) (string, error) {
	if sortBy == "" {
		sortBy = "id"
	}
	if order == "" {
		order = "asc"
	}
	if strings.Count(sortBy, ",") >= 8 || strings.Count(order, ",") >= 8 {
		return "", ErrInvalidSort
	}
	fields, directions := strings.Split(sortBy, ","), strings.Split(order, ",")
	if len(directions) != 1 && len(directions) != len(fields) {
		return "", ErrInvalidSort
	}
	terms := make([]string, 0, len(fields)+1)
	hasID := false
	for i, f := range fields {
		column, _ := sessionColumn(strings.TrimSpace(f))
		var dir string
		switch strings.ToLower(strings.TrimSpace(directions[i%len(directions)])) {
		case "asc", "ascending":
			dir = " ASC"
		case "desc", "descending":
			dir = " DESC"
		default:
			return "", ErrInvalidSort
		}
		if column == "" {
			return "", ErrInvalidSort
		}
		terms = append(terms, column+dir)
		hasID = hasID || column == "id"
	}
	if !hasID {
		terms = append(terms, "id ASC")
	}
	return " ORDER BY " + strings.Join(terms, ", "), nil
}

func (f SessionFilter) predicate() (string, error) {
	column, numeric := sessionColumn(f.Field)
	if !numeric {
		return "", ErrInvalidFilter
	}
	op, n := strings.ToUpper(f.Op), len(f.Values)
	switch op {
	case "==", "!=", "<", "<=", ">", ">=":
		if n == 1 {
			if op == "==" {
				op = "="
			}
			return column + " " + op + " ?", nil
		}
	case "IN", "NOT IN":
		if n >= 1 && n <= 255 {
			return column + " " + op + " (" + strings.Repeat("?, ", n-1) + "?)", nil
		}
	case "BETWEEN", "NOT BETWEEN":
		if n == 2 {
			return column + " " + op + " ? AND ?", nil
		}
	}
	return "", ErrInvalidFilter
}

var likeLiteral = strings.NewReplacer("=", "==", "%", "=%", "_", "=_")

func (t SessionSearch) predicate() (string, any, error) {
	column, numeric := sessionColumn(t.Field)
	if column == "" || t.Value == "" || strings.ContainsRune(t.Value, '\x00') {
		return "", nil, ErrInvalidSearch
	}
	method := strings.ToLower(t.Method)
	switch method {
	case "equals", "exactly":
		if numeric {
			value, err := strconv.ParseInt(t.Value, 10, 64)
			if err != nil {
				return "", nil, ErrInvalidSearch
			}
			return column + " = ?", value, nil
		}
		return column + " = ?", t.Value, nil
	case "", "include", "exclude", "starts", "ends":
		predicate, pattern := sessionLike(column, numeric, method, t.Value)
		return predicate, pattern, nil
	default:
		return "", nil, ErrInvalidSearch
	}
}

// Like the Python MySQL backend, use the column's native collation. A custom
// escape character makes %, _, and backslashes in a bound value literal.
func sessionLike(column string, numeric bool, method, value string) (predicate, pattern string) {
	if numeric {
		column = "CAST(" + column + " AS CHAR)"
	}
	pattern = likeLiteral.Replace(value)
	if method != "starts" {
		pattern = "%" + pattern
	}
	if method != "ends" {
		pattern += "%"
	}
	if method == "exclude" {
		return column + " NOT LIKE ? ESCAPE '='", pattern
	}
	return column + " LIKE ? ESCAPE '='", pattern
}
