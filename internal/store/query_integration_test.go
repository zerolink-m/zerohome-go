package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"errors"
	"net/url"
	"os"
	"reflect"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/zerolink-m/cursedapi-go/filtering"
	"github.com/zerolink-m/zerohome-go/internal/listquery"
)

func parseSessionList(t *testing.T, params url.Values) listquery.Query {
	t.Helper()
	q, err := listquery.ParseSessions(params)
	if err != nil {
		t.Fatalf("parse session list: %v", err)
	}
	return q
}

func encodedSessionFilter(expr string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(expr))
}

func TestListParsedSessionsScopedStream(t *testing.T) {
	now := time.Unix(3_000_000, 0)
	uid, cutoff := int64(11), idleCutoff(now)
	q := parseSessionList(t, url.Values{
		"limit": {"1"}, "offset": {"1"}, "sort_by": {"last_login,ua"}, "order": {"desc"},
		"search": {`a%_\=,１１`}, "search_column": {"ua,uid"}, "search_method": {"include,equals"},
		"filter": {encodedSessionFilter("id IN [2, 4, 5]")},
	})
	data := make([][]driver.Value, 0, 5)
	for id := int64(1); id <= 5; id++ {
		data = append(data, []driver.Value{id, uid, `a%_\=`, "::1", 10 - id, cutoff + 1, int64(1), int64(2)})
	}
	s := testStore(t,
		step{kind: "begin"},
		step{kind: "query", query: `SELECT 1 FROM users WHERE id = ?`, args: []any{uid}, data: [][]driver.Value{{int64(1)}}},
		step{kind: "exec", query: `DELETE FROM sessions WHERE uid = ? AND last_seen <= ?`, args: []any{uid, cutoff}},
		step{kind: "query", query: `SELECT id, uid, ua, ip, last_login, last_seen, added_at, updated_at FROM sessions` +
			` WHERE uid = ? AND last_seen > ? AND ua LIKE ? ESCAPE '=' AND uid = ? ORDER BY last_login DESC, ua DESC, id ASC`,
			args: []any{uid, cutoff, `%a=%=_\==%`, uid}, data: data},
		step{kind: "commit"},
	)
	got, total, err := s.ListParsedSessions(context.Background(), Principal{UserID: 2, Role: "admin"}, uid, q, now)
	if err != nil || total != 3 || len(got) != 1 || got[0].ID != 4 {
		t.Fatalf("page = %#v, total = %d, err = %v; want [4], 3, nil", got, total, err)
	}
}

func TestListParsedSessionsSQLPage(t *testing.T) {
	now := time.Unix(3_000_000, 0)
	uid, cutoff := int64(11), idleCutoff(now)
	q := parseSessionList(t, url.Values{
		"limit": {"1"}, "offset": {"2"}, "sort_by": {"ip,ua"},
		"search": {`'x'' OR 1=1 --'`}, "search_column": {"ua"}, "search_method": {"exactly"},
	})
	const where = ` WHERE uid = ? AND last_seen > ? AND ua = ?`
	args := []any{uid, cutoff, "x' OR 1=1 --"}
	s := testStore(t,
		step{kind: "begin"},
		step{kind: "query", query: `SELECT 1 FROM users WHERE id = ?`, args: []any{uid}, data: [][]driver.Value{{int64(1)}}},
		step{kind: "exec", query: `DELETE FROM sessions WHERE uid = ? AND last_seen <= ?`, args: []any{uid, cutoff}},
		step{kind: "query", query: `SELECT COUNT(*) FROM sessions` + where, args: args, data: [][]driver.Value{{int64(3)}}},
		step{kind: "query", query: `SELECT id, uid, ua, ip, last_login, last_seen, added_at, updated_at FROM sessions` + where + ` ORDER BY ip ASC, id ASC LIMIT ? OFFSET ?`,
			args: append(args, int64(1), int64(2)), data: [][]driver.Value{{int64(5), uid, args[2], "::1", int64(8), cutoff + 1, int64(5), int64(6)}}},
		step{kind: "commit"},
	)
	got, total, err := s.ListParsedSessions(context.Background(), Principal{UserID: uid, Role: "user"}, uid, q, now)
	if err != nil || total != 3 || len(got) != 1 || got[0].ID != 5 {
		t.Fatalf("page = %#v, total = %d, err = %v; want [5], 3, nil", got, total, err)
	}
}

func TestListParsedSessionsValidatesBeforeDB(t *testing.T) {
	owner := Principal{UserID: 11, Role: "user"}
	const uid = 11
	for _, tc := range []struct {
		name string
		p    Principal
		q    listquery.Query
		want error
	}{
		{"nonowner", Principal{UserID: 2, Role: "user"}, listquery.Query{}, ErrForbidden},
		{"anonymous admin", Principal{Role: "admin"}, listquery.Query{}, ErrForbidden},
		{"secret sort field", owner, listquery.Query{Sort: []filtering.SortTerm{{Field: "token_hash"}}}, ErrInvalidSort},
		{"secret search field", owner, listquery.Query{Search: []listquery.SearchTerm{{Field: "token_hash", Method: "include", Value: "test"}}}, ErrInvalidSearch},
		{"invalid pagination", owner, listquery.Query{Offset: -1}, ErrInvalidPage},
		{"valid", owner, listquery.Query{}, ErrNoDB},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := (Store{}).ListParsedSessions(context.Background(), tc.p, uid, tc.q, time.Now())
			if !errors.Is(err, tc.want) {
				t.Fatalf("error = %v, want %v", err, tc.want)
			}
		})
	}
}

// ZEROHOME_TEST_MYSQL_DSN must point to a dedicated test database. All tables
// are connection-local, so the test cannot modify existing persistent tables.
func TestListParsedSessionsMySQL(t *testing.T) {
	dsn := os.Getenv("ZEROHOME_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set ZEROHOME_TEST_MYSQL_DSN to run against MySQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	exec := func(stmt string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, stmt, args...); err != nil {
			t.Fatalf("fixture statement failed: %v", err)
		}
	}
	exec(`CREATE TEMPORARY TABLE users (id INT PRIMARY KEY) ENGINE=InnoDB`)
	exec(`CREATE TEMPORARY TABLE sessions (
		id INT PRIMARY KEY, uid INT NOT NULL, ua VARCHAR(255) NOT NULL, ip VARCHAR(255) NOT NULL,
		last_login BIGINT NOT NULL, last_seen BIGINT NOT NULL, added_at BIGINT NOT NULL, updated_at BIGINT NOT NULL,
		token_hash VARCHAR(64), INDEX (uid)
	) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci`)
	exec(`INSERT INTO users VALUES (11), (12)`)
	now := time.Unix(3_000_000, 0)
	cutoff := idleCutoff(now)
	for _, row := range []struct {
		id, uid     int
		ua          string
		login, seen int64
	}{
		{1, 11, `aXQ\=end`, 20, cutoff + 1},
		{2, 11, `a%_\=end`, 20, cutoff + 1},
		{3, 11, `Á%_\=end`, 20, cutoff + 2},
		{4, 11, `Z%_\=end`, 20, cutoff + 2},
		{5, 11, `a%_\=END`, 21, cutoff + 2},
		{6, 11, `a%_\=`, 21, cutoff + 2},
		{7, 11, `a%_\=end`, 22, cutoff},
		{8, 12, `a%_\=end`, 22, cutoff + 1},
		{9, 12, `a%_\=end`, 22, cutoff},
	} {
		exec(`INSERT INTO sessions VALUES (?, ?, ?, '127.0.0.1', ?, ?, 1, 2, 'not public')`, row.id, row.uid, row.ua, row.login, row.seen)
	}
	s := Store{DB: db}
	p := Principal{UserID: 12, Role: "admin"}
	for _, tc := range []struct {
		name   string
		params url.Values
		ids    []int64
		total  int64
	}{
		{"default order ignores standalone desc", url.Values{"order": {"desc"}}, []int64{1, 2, 3, 4, 5, 6}, 6},
		{"mixed sort native collation", url.Values{"sort_by": {"last_login,ua"}, "order": {"desc,asc"}}, []int64{6, 5, 2, 3, 1, 4}, 6},
		{"omitted order applies to first field only", url.Values{"sort_by": {"last_login,ua"}}, []int64{1, 2, 3, 4, 5, 6}, 6},
		{"explicit single order broadcasts", url.Values{"sort_by": {"last_login,ua"}, "order": {"desc"}}, []int64{5, 6, 4, 1, 2, 3}, 6},
		{"literal search and numeric equality before paging", url.Values{
			"search": {`%_\=,+２_０`}, "search_column": {"ua,last_login"}, "search_method": {"include,equals"}, "limit": {"1"}, "offset": {"1"},
		}, []int64{3}, 3},
		{"starts uses native accent and case comparison", url.Values{
			"search": {`A%_\=`}, "search_column": {"ua"}, "search_method": {"starts"},
		}, []int64{2, 3, 5, 6}, 4},
		{"ends and exclude", url.Values{
			"search": {`end,%_\=`}, "search_column": {"ua"}, "search_method": {"ends,exclude"},
		}, []int64{1}, 1},
		{"exact text uses native equality", url.Values{
			"search": {`A%_\=end`}, "search_column": {"ua"}, "search_method": {"exactly"},
		}, []int64{2, 3, 5}, 3},
		{"numeric prefix via cast", url.Values{
			"search": {"2"}, "search_column": {"last_login"}, "search_method": {"starts"},
		}, []int64{1, 2, 3, 4, 5, 6}, 6},
		{"filter before paging and after search", url.Values{
			"search": {`%_\=`}, "search_column": {"ua"}, "sort_by": {"last_login,ua"}, "order": {"desc,asc"},
			"filter": {encodedSessionFilter("(last_login BETWEEN 20 AND 21 AND NOT id IN [2, 6]) OR uid == 12")}, "limit": {"1"}, "offset": {"1"},
		}, []int64{3}, 3},
		{"filter with out-of-range page", url.Values{
			"filter": {encodedSessionFilter("id != 2")}, "offset": {"500"},
		}, []int64{}, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := parseSessionList(t, tc.params)
			got, total, err := s.ListParsedSessions(ctx, p, 11, q, now)
			ids := make([]int64, 0, len(got))
			for _, row := range got {
				ids = append(ids, row.ID)
				if row.UID != 11 || row.LastSeen <= cutoff {
					t.Errorf("unexpected row outside scope: %#v", row)
				}
			}
			if err != nil || total != tc.total || got == nil || !reflect.DeepEqual(ids, tc.ids) {
				t.Fatalf("ids = %v, total = %d, err = %v; want %v, %d, nil", ids, total, err, tc.ids, tc.total)
			}
		})
	}
	var owned, other int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(CASE WHEN uid = 11 THEN 1 END), COUNT(CASE WHEN uid = 12 THEN 1 END) FROM sessions WHERE last_seen <= ?`, cutoff).Scan(&owned, &other); err != nil || owned != 0 || other != 1 {
		t.Fatalf("expired rows owned = %d, other = %d, err = %v; want 0, 1, nil", owned, other, err)
	}
}
