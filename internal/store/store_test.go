package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestAuthenticate(t *testing.T) {
	now := time.Unix(2_900_000, 900_000_000)
	cutoff := idleCutoff(now)
	token := strings.Repeat("a", 43)
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(token)))
	row := func(lastSeen int64, hash string) step {
		return step{kind: "query", query: lookupBearer, args: []any{digest}, data: [][]driver.Value{{int64(7), int64(11), "admin", lastSeen, hash}}}
	}
	remove := func(n int64) step {
		return step{kind: "exec", query: deleteExpiredBearer, args: []any{int64(7), digest, cutoff}, affected: n}
	}
	missing := step{kind: "query", query: lookupBearer, args: []any{digest}}
	failed := errors.New("database failure")
	for _, tc := range []struct {
		name, token string
		steps       []step
		wantErr     error
	}{
		{"missing", "\t", nil, ErrTokenMissing},
		{"malformed", "Bearer " + token, nil, ErrTokenInvalid},
		{"unknown or revoked", token, []step{missing}, ErrTokenInvalid},
		{"different digest under collation", token, []step{row(cutoff+1, strings.ToUpper(digest))}, ErrTokenInvalid},
		{"active", " " + token, []step{row(cutoff+1, digest)}, nil},
		{"expired at cutoff", token, []step{row(cutoff, digest), remove(1)}, ErrTokenExpired},
		{"concurrent refresh", token, []step{row(cutoff, digest), remove(0), row(cutoff+1, digest)}, nil},
		{"concurrent revoke", token, []step{row(cutoff, digest), remove(0), missing}, ErrTokenInvalid},
		{"backend failed", token, []step{{kind: "query", query: lookupBearer, args: []any{digest}, err: failed}}, failed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := testStore(t, tc.steps...).Authenticate(context.Background(), tc.token, now)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Authenticate error = %v, want %v", err, tc.wantErr)
			}
			want := Principal{}
			if tc.wantErr == nil {
				want = Principal{UserID: 11, SessionID: 7, Role: "admin"}
			}
			if p != want {
				t.Fatalf("principal = %#v, want %#v", p, want)
			}
		})
	}
}

func TestAuthenticateRequest(t *testing.T) {
	now := time.Unix(2_900_000, 0)
	cutoff := idleCutoff(now)
	token := strings.Repeat("a", 43)
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(token)))
	row := func(lastSeen int64, ua string) step {
		return step{kind: "query", query: lookupRequestBearer, args: []any{digest}, data: [][]driver.Value{{int64(7), int64(11), "user", lastSeen, digest, ua}}}
	}
	update := func(old, new string, n int64) step {
		return step{kind: "exec", query: updateBearerUA, args: []any{new, now.Unix(), now.Unix(), int64(7), digest, cutoff, old}, affected: n}
	}
	refresh := func(n int64, err error) step {
		return step{kind: "exec", query: `UPDATE sessions SET last_seen = ? WHERE id = ? AND CAST(token_hash AS BINARY) = CAST(? AS BINARY) AND last_seen > ? AND last_seen < ?`,
			args: []any{now.Unix(), int64(7), digest, cutoff, now.Unix()}, affected: n, err: err}
	}
	revoke := step{kind: "exec", query: deleteMismatchedBearer, args: []any{int64(7), digest}, affected: 1}
	revokeFailed := revoke
	revokeFailed.err = errors.New("database failure")
	for _, tc := range []struct {
		name, ua string
		steps    []step
		wantErr  error
	}{
		{"unchanged UA before refresh interval", "Browser/10.1", []step{row(now.Unix()-59, "Browser/10.1")}, nil},
		{"unchanged UA refreshes at 60 seconds", "Browser/10.1", []step{row(now.Unix()-60, "Browser/10.1"), refresh(1, nil)}, nil},
		{"zero-row refresh is not an auth failure", "Browser/10.1", []step{row(cutoff+1, "Browser/10.1"), refresh(0, nil)}, nil},
		{"failed refresh is not an auth failure", "Browser/10.1", []step{row(cutoff+1, "Browser/10.1"), refresh(0, errors.New("database failure"))}, nil},
		{"compatible UA updates atomically", "Browser/12.3", []step{row(cutoff+1, "Browser/10.1"), update("Browser/10.1", "Browser/12.3", 1)}, nil},
		{"Unicode decimal digits", "Browser/１２", []step{row(cutoff+1, "Browser/10"), update("Browser/10", "Browser/１２", 1)}, nil},
		{"incompatible UA revokes", "Other/1.0", []step{row(cutoff+1, "Browser/10.1"), revoke}, ErrUserAgentMismatch},
		{"missing UA is a mismatch", "", []step{row(cutoff+1, "Browser/10.1"), revoke}, ErrUserAgentMismatch},
		{"failed UA revocation returns backend error", "Other/1.0", []step{row(cutoff+1, "Browser/10.1"), revokeFailed}, revokeFailed.err},
		{"expired before UA checks", "Other/1.0", []step{row(cutoff, "Browser/10.1"), {kind: "exec", query: deleteExpiredBearer, args: []any{int64(7), digest, cutoff}, affected: 1}}, ErrTokenExpired},
		{"concurrent compatible update", "Browser/12.3", []step{row(cutoff+1, "Browser/10.1"), update("Browser/10.1", "Browser/12.3", 0), row(now.Unix(), "Browser/12.3")}, nil},
		{"concurrent revoke during update", "Browser/12.3", []step{row(cutoff+1, "Browser/10.1"), update("Browser/10.1", "Browser/12.3", 0), {kind: "query", query: lookupRequestBearer, args: []any{digest}}}, ErrTokenInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := testStore(t, tc.steps...).AuthenticateRequest(context.Background(), token, tc.ua, now)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("AuthenticateRequest error = %v, want %v", err, tc.wantErr)
			}
			want := Principal{}
			if tc.wantErr == nil {
				want = Principal{UserID: 11, SessionID: 7, Role: "user"}
			}
			if p != want {
				t.Fatalf("principal = %#v, want %#v", p, want)
			}
		})
	}
}

func TestAuthenticateDiscoveryDoesNotWrite(t *testing.T) {
	now := time.Unix(2_900_000, 0)
	cutoff := idleCutoff(now)
	token := strings.Repeat("a", 43)
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(token)))
	for _, tc := range []struct {
		name, ua string
		seen     int64
		wantErr  error
	}{
		{"no activity refresh", "Browser/10.1", cutoff + 1, nil},
		{"no rebind", "Browser/12.3", cutoff + 1, nil},
		{"no revoke", "Other/1.0", cutoff + 1, ErrUserAgentMismatch},
		{"no cleanup", "Browser/10.1", cutoff, ErrTokenExpired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testStore(t, step{kind: "query", query: lookupRequestBearer, args: []any{digest},
				data: [][]driver.Value{{int64(7), int64(11), "user", tc.seen, digest, "Browser/10.1"}}})
			want := Principal{}
			if tc.wantErr == nil {
				want = Principal{SessionID: 7, UserID: 11, Role: "user"}
			}
			p, err := s.AuthenticateDiscovery(context.Background(), token, tc.ua, now)
			if p != want || !errors.Is(err, tc.wantErr) {
				t.Fatalf("AuthenticateDiscovery = %#v, %v; want %#v, %v", p, err, want, tc.wantErr)
			}
		})
	}
}

func TestListSessions(t *testing.T) {
	now := time.Unix(3_000_000, 0)
	uid, cutoff := int64(11), idleCutoff(now)
	const ownerSQL = `SELECT 1 FROM users WHERE id = ?`
	const where = ` WHERE uid = ? AND last_seen > ? AND last_login BETWEEN ? AND ? AND id NOT IN (?, ?) AND ua LIKE ? ESCAPE '='`
	t.Run("scoped filtered page", func(t *testing.T) {
		args := []any{uid, cutoff, int64(5), int64(10), int64(6), int64(7), "%x=%=_%"}
		s := testStore(t,
			step{kind: "begin"},
			step{kind: "query", query: ownerSQL, args: []any{uid}, data: [][]driver.Value{{int64(1)}}},
			step{kind: "exec", query: `DELETE FROM sessions WHERE uid = ? AND last_seen <= ?`, args: []any{uid, cutoff}, affected: 1},
			step{kind: "query", query: `SELECT COUNT(*) FROM sessions` + where, args: args, data: [][]driver.Value{{int64(4)}}},
			step{kind: "query", query: `SELECT id, uid, ua, ip, last_login, last_seen, added_at, updated_at FROM sessions` + where + ` ORDER BY last_seen DESC, ua ASC, id ASC LIMIT ? OFFSET ?`,
				args: append(args, int64(1), int64(2)), data: [][]driver.Value{{int64(9), uid, "x%_", "127.0.0.1", int64(8), cutoff + 1, int64(5), int64(6)}}},
			step{kind: "commit"},
		)
		q := SessionQuery{Limit: 1, Offset: 2, SortBy: "last_seen,ua", Order: "desc,asc",
			Filters: []SessionFilter{{Field: "last_login", Op: "BETWEEN", Values: []int64{5, 10}}, {Field: "id", Op: "NOT IN", Values: []int64{6, 7}}},
			Search:  []SessionSearch{{Field: "ua", Value: "x%_"}},
		}
		got, total, err := s.ListSessions(context.Background(), Principal{UserID: 2, Role: "admin"}, uid, q, now)
		want := []Session{{ID: 9, UID: uid, UA: "x%_", IP: "127.0.0.1", LastLogin: 8, LastSeen: cutoff + 1, AddedAt: 5, UpdatedAt: 6}}
		if err != nil || total != 4 || !reflect.DeepEqual(got, want) {
			t.Fatalf("ListSessions = %#v, %d, %v; want %#v, 4, nil", got, total, err, want)
		}
	})
	t.Run("forbidden before database access", func(t *testing.T) {
		_, _, err := (Store{}).ListSessions(context.Background(), Principal{UserID: 2, Role: "user"}, uid, SessionQuery{}, now)
		if !errors.Is(err, ErrForbidden) {
			t.Fatalf("error = %v, want %v", err, ErrForbidden)
		}
	})
	t.Run("missing target user", func(t *testing.T) {
		s := testStore(t, step{kind: "begin"}, step{kind: "query", query: ownerSQL, args: []any{uid}}, step{kind: "rollback"})
		_, _, err := s.ListSessions(context.Background(), Principal{UserID: 2, Role: "admin"}, uid, SessionQuery{}, now)
		if !errors.Is(err, ErrUserNotFound) {
			t.Fatalf("error = %v, want %v", err, ErrUserNotFound)
		}
	})
	t.Run("out of range page retains total", func(t *testing.T) {
		s := testStore(t, step{kind: "begin"},
			step{kind: "query", query: ownerSQL, args: []any{uid}, data: [][]driver.Value{{int64(1)}}},
			step{kind: "exec", query: `DELETE FROM sessions WHERE uid = ? AND last_seen <= ?`, args: []any{uid, cutoff}},
			step{kind: "query", query: `SELECT COUNT(*) FROM sessions WHERE uid = ? AND last_seen > ?`, args: []any{uid, cutoff}, data: [][]driver.Value{{int64(3)}}},
			step{kind: "commit"},
		)
		got, total, err := s.ListSessions(context.Background(), Principal{UserID: uid, Role: "user"}, uid, SessionQuery{Offset: 3}, now)
		if err != nil || got == nil || len(got) != 0 || total != 3 {
			t.Fatalf("ListSessions = %#v, %d, %v; want empty non-nil slice, 3, nil", got, total, err)
		}
	})
}

func TestSessionQueryValidation(t *testing.T) {
	_, order, _, limit, err := (SessionQuery{}).build(1, 0)
	if err != nil || order != " ORDER BY id ASC" || limit != 25 {
		t.Fatalf("default page order = %q, limit = %d, err = %v", order, limit, err)
	}
	for _, tc := range []struct {
		q    SessionQuery
		want error
	}{
		{SessionQuery{SortBy: "token_hash"}, ErrInvalidSort},
		{SessionQuery{SortBy: "ua", Order: "asc,desc"}, ErrInvalidSort},
		{SessionQuery{Limit: 256}, ErrLimitTooLarge},
		{SessionQuery{Limit: -1}, ErrInvalidPage},
		{SessionQuery{Offset: -1}, ErrInvalidPage},
		{SessionQuery{Filters: []SessionFilter{{Field: "last_seen", Op: "OR", Values: []int64{1}}}}, ErrInvalidFilter},
		{SessionQuery{Filters: []SessionFilter{{Field: "ua", Op: "==", Values: []int64{1}}}}, ErrInvalidFilter},
		{SessionQuery{Filters: []SessionFilter{{Field: "id", Op: "IN"}}}, ErrInvalidFilter},
		{SessionQuery{Search: []SessionSearch{{Field: "id", Method: "equals", Value: "x"}}}, ErrInvalidSearch},
	} {
		_, _, _, _, err := tc.q.build(1, 0)
		if !errors.Is(err, tc.want) {
			t.Errorf("query %#v: error = %v, want %v", tc.q, err, tc.want)
		}
	}
}

// Package-local driver verifies SQL and bound arguments without external dependencies.
type step struct {
	kind, query string
	args        []any
	data        [][]driver.Value
	affected    int64
	err         error
}

type script struct {
	t     *testing.T
	steps []step
}

func testStore(t *testing.T, steps ...step) Store {
	s := &script{t: t, steps: steps}
	db := sql.OpenDB(s)
	t.Cleanup(func() {
		_ = db.Close()
		if len(s.steps) != 0 {
			t.Errorf("unconsumed SQL script: %#v", s.steps)
		}
	})
	return Store{DB: db}
}

func (s *script) next(kind, query string, args []driver.NamedValue) step {
	s.t.Helper()
	if len(s.steps) == 0 {
		s.t.Fatalf("unexpected %s %s", kind, query)
	}
	want := s.steps[0]
	s.steps = s.steps[1:]
	var values []any
	for _, arg := range args {
		values = append(values, arg.Value)
	}
	if kind != want.kind || query != want.query || !reflect.DeepEqual(values, want.args) {
		s.t.Fatalf("SQL got %s %q %v; want %s %q %v", kind, query, values, want.kind, want.query, want.args)
	}
	return want
}

func (s *script) Connect(context.Context) (driver.Conn, error) { return s, nil }
func (s *script) Driver() driver.Driver                        { return s }
func (s *script) Open(string) (driver.Conn, error)             { return s, nil }
func (s *script) Close() error                                 { return nil }
func (s *script) Prepare(string) (driver.Stmt, error)          { return nil, errors.New("unexpected Prepare") }
func (s *script) Begin() (driver.Tx, error)                    { return nil, errors.New("unexpected Begin") }

func (s *script) BeginTx(_ context.Context, opt driver.TxOptions) (driver.Tx, error) {
	if opt.Isolation != driver.IsolationLevel(sql.LevelRepeatableRead) {
		s.t.Fatalf("unexpected isolation %d", opt.Isolation)
	}
	return s, s.next("begin", "", nil).err
}

func (s *script) Commit() error   { return s.next("commit", "", nil).err }
func (s *script) Rollback() error { return s.next("rollback", "", nil).err }

func (s *script) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	step := s.next("exec", query, args)
	return driver.RowsAffected(step.affected), step.err
}

func (s *script) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	step := s.next("query", query, args)
	rows := &scriptRows{data: step.data}
	if len(step.data) > 0 {
		rows.columns = make([]string, len(step.data[0]))
	}
	return rows, step.err
}

type scriptRows struct {
	data    [][]driver.Value
	columns []string
}

func (r *scriptRows) Columns() []string { return r.columns }
func (r *scriptRows) Close() error      { return nil }
func (r *scriptRows) Next(dest []driver.Value) error {
	if len(r.data) == 0 {
		return io.EOF
	}
	copy(dest, r.data[0])
	r.data = r.data[1:]
	return nil
}
