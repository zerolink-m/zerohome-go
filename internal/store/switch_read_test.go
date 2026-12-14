package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/zerolink-m/cursedapi-go/filtering"
	"github.com/zerolink-m/zerohome-go/internal/listquery"
)

func switchFixtureRow(id, owner, isMain int64, parent, notify, raw driver.Value) []driver.Value {
	return []driver.Value{id, owner, "Switch", int64(1), notify, raw, nil, int64(0), int64(6), nil, nil, int64(5), int64(4), isMain, parent}
}

func TestListSwitchesScopesCountPageAndChildren(t *testing.T) {
	p := Principal{UserID: 7, Role: "user"}
	projection, _ := switchProjection(p)
	visible, _ := switchVisibility(p)
	where := visible + ` AND sw.parent IS NULL AND CAST(sw.name AS CHAR) LIKE ? ESCAPE '='`
	s := testStore(t,
		step{kind: "begin"},
		step{kind: "query", query: `SELECT COUNT(*) FROM switches AS sw WHERE ` + where, args: []any{int64(7), int64(7), int64(7), "x=%=_==%"}, data: [][]driver.Value{{int64(5)}}},
		step{kind: "query", query: projection + where + ` ORDER BY sw.name DESC, sw.id ASC LIMIT ? OFFSET ?`, args: []any{int64(7), int64(7), int64(7), int64(7), int64(7), "x=%=_==%", int64(2), int64(1)}, data: [][]driver.Value{
			switchFixtureRow(5, 7, 1, nil, int64(0), []byte(`{"secret":"owner-visible"}`)),
			switchFixtureRow(6, 8, 1, nil, nil, nil),
		}},
		step{kind: "query", query: projection + visible + ` AND sw.parent IN (?, ?) ORDER BY sw.id ASC`, args: []any{int64(7), int64(7), int64(7), int64(7), int64(7), int64(5), int64(6)}, data: [][]driver.Value{
			switchFixtureRow(9, 8, 0, int64(5), nil, []byte(`{"secret":"never-export"}`)), // even if restricted raw metadata reached our scanner
		}},
		step{kind: "commit"},
	)
	q := RuntimeQuery{Limit: 2, Offset: 1, Sort: []filtering.SortTerm{{Field: "name", Desc: true}}, Search: []listquery.SearchTerm{{Field: "name", Method: "starts", Value: "x%_="}}}
	items, total, err := s.ListSwitches(context.Background(), p, q)
	if err != nil || len(items) != 2 || total != 5 || len(items[0].Children) != 1 || items[0].Children[0].ID != 9 || items[1].Children == nil || len(items[1].Children) != 0 {
		t.Fatalf("bad result: %+v, total %d, error %v", items, total, err)
	}
	b, err := json.Marshal(items)
	if err != nil || strings.Contains(string(b), "never-export") || strings.Count(string(b), `"notify"`) != 1 || strings.Count(string(b), `"control_metadata"`) != 1 || !strings.Contains(string(b), `"children":null`) || !strings.Contains(string(b), `"children":[]`) || !strings.Contains(string(b), `"state_updated_at":6`) {
		t.Fatalf("wrong shape or projection: %s (%v)", b, err)
	}
}

func TestSwitchDiscoveryVisibility(t *testing.T) {
	ctx := context.Background()
	if err := (Store{}).CheckSwitchDiscovery(ctx, Principal{Role: "admin"}, 9); err != ErrForbidden {
		t.Fatalf("anonymous check: %v", err)
	}
	for _, role := range []string{"user", "admin"} {
		p := Principal{UserID: 7, Role: role}
		visible, args := switchVisibility(p)
		query := `SELECT 1 FROM switches AS sw WHERE ` + visible + ` AND sw.id = ?`
		s := testStore(t,
			step{kind: "query", query: query, args: append(args, int64(9)), data: [][]driver.Value{{int64(1)}}},
			step{kind: "query", query: query, args: append(args, int64(10))},
		)
		if err := s.CheckSwitchDiscovery(ctx, p, 9); err != nil {
			t.Fatal(err)
		}
		if err := s.CheckSwitchDiscovery(ctx, p, 10); err != ErrSwitchNotFound {
			t.Fatalf("invisible switch: %v", err)
		}
	}
}

func TestSwitchVisibilityPredicates(t *testing.T) {
	p := Principal{UserID: 7, Role: "user"}
	visible, args := switchVisibility(p)
	for _, required := range []string{
		"sw.control_protocol IS NULL", "sw.control_protocol <> 'ufanet-smart-home'", "cr.connection_id = sw.connection_id", "cr.external_id = sw.external_id",
		"cr.resource_type = 'skud'", "cr.available = 1", "JSON_TYPE(JSON_EXTRACT(cr.capabilities, '$.open')) = 'BOOLEAN'", "JSON_UNQUOTE(JSON_EXTRACT(cr.capabilities, '$.open')) = 'true'",
		"sw.owner = ? OR (sw.enabled = 1 AND", "(i.recipient_id IS NULL OR i.recipient_id = u.id) AND CAST(LOWER(u.email) AS BINARY) = CAST(LOWER(i.email) AS BINARY)", "i.device_type = 'switches' AND i.device_id = sw.id AND i.status = 'accepted' AND u.id = ?",
		"sw.added_by = 'auto'", "i.device_type = 'connections' AND i.device_id = c.id", "c.id = sw.connection_id AND c.uid = sw.owner AND c.enabled = 1", "i.status = 'accepted' AND i.recipient_id = ?",
	} {
		if !strings.Contains(visible, required) {
			t.Errorf("missing restriction %q", required)
		}
	}
	if !slices.Equal(args, []any{int64(7), int64(7), int64(7)}) {
		t.Fatalf("unexpected scope args: %v", args)
	}
	admin, args := switchVisibility(Principal{UserID: 7, Role: "admin"})
	if len(args) != 0 || !strings.HasPrefix(visible, admin+" AND (sw.owner = ?") || !strings.Contains(admin, "c.enabled = 1") || strings.Contains(admin, "invitation") {
		t.Fatalf("unexpected admin scope: %q, %v", admin, args)
	}
	proj, args := switchProjection(p)
	if !strings.Contains(proj, "CASE WHEN sw.owner = ? THEN sw.notify END, CASE WHEN sw.owner = ? THEN sw.control_metadata END") || !slices.Equal(args, []any{int64(7), int64(7)}) {
		t.Fatalf("unexpected restricted projection: %q, %v", proj, args)
	}
}

func TestGetSwitchesBulkIsOrderedAndAllOrNothing(t *testing.T) {
	p := Principal{UserID: 33, Role: "admin"}
	projection, _ := switchProjection(p)
	visible, _ := switchVisibility(p)
	bulk := projection + visible + ` AND sw.id IN (?, ?)`
	first := switchFixtureRow(2, 8, 0, nil, int64(0), nil)
	second := switchFixtureRow(9, 7, 0, int64(5), int64(1), []byte(`{"full":true}`))
	for _, missing := range []bool{false, true} {
		data, finish := [][]driver.Value{first, second}, "commit"
		if missing {
			data, finish = data[:1], "rollback"
		}
		s := testStore(t,
			step{kind: "begin"},
			step{kind: "query", query: bulk, args: []any{int64(9), int64(2)}, data: data},
			step{kind: finish},
		)
		out, err := s.GetSwitches(context.Background(), p, []int64{9, 2})
		if missing {
			if out != nil || !errors.Is(err, ErrSwitchNotFound) {
				t.Fatalf("partial bulk result: %+v (%v)", out, err)
			}
			continue
		}
		if err != nil || len(out) != 2 || out[0].ID != 9 || out[1].ID != 2 || string(out[1].ControlMetadata) != "null" || out[1].Notify == nil || *out[1].Notify != 0 {
			t.Fatalf("unexpected bulk result: %+v (%v)", out, err)
		}
	}
}

// Run only against a disposable MySQL server published on loopback. MySQL
// prohibits opening a TEMPORARY table from both invitation subqueries, so this
// test creates its own randomized schema and never opens an existing schema.
func TestSwitchReadsMySQL(t *testing.T) {
	dsn := os.Getenv("ZEROHOME_SWITCH_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set ZEROHOME_SWITCH_TEST_MYSQL_DSN to run against disposable MySQL")
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal("invalid switch test DSN")
	}
	host, port, err := net.SplitHostPort(cfg.Addr)
	if err != nil || cfg.DBName != "" || cfg.Net != "tcp" || !net.ParseIP(host).IsLoopback() || port == "" {
		t.Fatal("switch test requires an explicit TCP loopback DSN without a database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	control, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	key := make([]byte, 12)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	schema := "zerohome_switch_test_" + hex.EncodeToString(key)
	if _, err := control.ExecContext(ctx, `CREATE DATABASE `+schema+` CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci`); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanupCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if _, err := control.ExecContext(cleanupCtx, `DROP DATABASE `+schema); err != nil {
			t.Errorf("drop scratch schema: %v", err)
		}
	}()
	cfg.DBName = schema
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	testSwitchReadsMySQL(t, ctx, db)
}

func setupSwitchMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	for _, stmt := range []string{
		`CREATE TABLE users (id INT PRIMARY KEY, email VARCHAR(255) NOT NULL)`,
		`CREATE TABLE invitations (id INT PRIMARY KEY, device_type ENUM('cams','switches','connections'), device_id INT, email VARCHAR(255), status ENUM('pending','accepted'), recipient_id INT)`,
		`CREATE TABLE connections (id INT PRIMARY KEY, uid INT NOT NULL, enabled SMALLINT NOT NULL)`,
		`CREATE TABLE connection_resources (id INT PRIMARY KEY, connection_id INT, external_id VARCHAR(255), resource_type VARCHAR(255), available SMALLINT, capabilities JSON)`,
		`CREATE TABLE switches (id INT PRIMARY KEY, owner INT NOT NULL, name VARCHAR(255) NOT NULL, enabled SMALLINT NOT NULL,
			notify SMALLINT NOT NULL DEFAULT 0, control_protocol VARCHAR(255), control_metadata JSON, state SMALLINT NOT NULL DEFAULT 0,
			state_updated_at BIGINT NOT NULL DEFAULT 10, last_used BIGINT, last_used_by INT, updated_at BIGINT NOT NULL DEFAULT 20,
			added_at BIGINT NOT NULL DEFAULT 10, parent INT, is_main SMALLINT NOT NULL, added_by ENUM('user','auto'), connection_id INT, external_id VARCHAR(255))`,
		`INSERT INTO users VALUES (1,'owner@example.invalid'),(2,'guest@example.invalid'),(3,'admin@example.invalid'),(4,'unrelated@example.invalid')`,
		`INSERT INTO connections VALUES (20,1,1),(21,1,0),(22,4,1)`,
		`INSERT INTO invitations VALUES
			(1,'switches',10,'GUEST@example.invalid','accepted',NULL), (2,'switches',11,'guest@example.invalid','accepted',2),
			(3,'switches',12,'guest@example.invalid','pending',2), (4,'connections',20,'old-guest@example.invalid','accepted',2),
			(5,'connections',21,'guest@example.invalid','accepted',2), (6,'connections',22,'guest@example.invalid','accepted',2),
			(7,'switches',13,'unrelated@example.invalid','accepted',2),
			(9,'switches',50,'guest@example.invalid','accepted',1)`,
		`INSERT INTO connection_resources VALUES
			(1,20,'door','skud',1,'{"open":true}'), (2,20,'gone','skud',0,'{"open":true}'),
			(3,20,'not-open','skud',1,'{"open":false}'), (4,20,'camera','camera',1,'{"open":true}'),
			(5,21,'disabled-connection','skud',1,'{"open":true}'), (6,20,'string-open','skud',1,'{"open":"true"}')`,
		`INSERT INTO switches (id,owner,name,enabled,control_protocol,control_metadata,parent,is_main,added_by,connection_id,external_id) VALUES
			(10,1,'direct',1,NULL,'{"secret":"owner only"}',NULL,0,'user',NULL,NULL),
			(11,1,'disabled',0,'custom',NULL,NULL,0,'user',NULL,NULL),
			(12,1,'pending',1,'custom',NULL,NULL,0,'user',NULL,NULL),
			(13,1,'email mismatch',1,'custom',NULL,NULL,0,'user',NULL,NULL),
			(30,1,'door',1,'ufanet-smart-home','{"secret":"owner only"}',NULL,1,'auto',20,'door'),
			(31,1,'child',1,'ufanet-smart-home','{"secret":"owner only"}',30,0,'auto',20,'door'),
			(32,1,'disabled child',0,'ufanet-smart-home',NULL,30,0,'auto',20,'door'),
			(33,1,'available by direct owner only',1,'tuya',NULL,30,0,'auto',22,'mismatch'),
			(40,1,'gone',1,'ufanet-smart-home',NULL,NULL,1,'auto',20,'gone'),
			(41,1,'not open',1,'ufanet-smart-home',NULL,NULL,1,'auto',20,'not-open'),
			(42,1,'wrong type',1,'ufanet-smart-home',NULL,NULL,1,'auto',20,'camera'),
			(43,1,'disabled connection',1,'ufanet-smart-home',NULL,NULL,1,'auto',21,'disabled-connection'),
			(44,1,'malformed open',1,'ufanet-smart-home',NULL,NULL,1,'auto',20,'string-open'),
			(45,1,'mismatched connection owner',1,'tuya',NULL,NULL,1,'auto',22,'mismatch'),
			(46,1,'disabled non-Ufanet connection',1,'tuya',NULL,NULL,1,'auto',21,'disabled-non-ufanet'),
			(50,4,'unrelated',1,NULL,NULL,NULL,0,'user',NULL,NULL)`,
	} {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("create switch fixtures: %v", err)
		}
	}
}

func testSwitchReadsMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	setupSwitchMySQL(t, ctx, db)
	s := Store{DB: db}
	guest, owner, admin := Principal{UserID: 2, Role: "user"}, Principal{UserID: 1, Role: "user"}, Principal{UserID: 3, Role: "admin"}
	checkIDs := func(rows []SwitchMetadata, want []int64) {
		t.Helper()
		var ids []int64
		for _, row := range rows {
			ids = append(ids, row.ID)
		}
		if !slices.Equal(ids, want) {
			t.Fatalf("got IDs %v, want %v", ids, want)
		}
	}
	q := RuntimeQuery{Limit: 25}
	rows, total, err := s.ListSwitches(ctx, guest, q)
	if err != nil || total != 2 || len(rows) != 2 {
		t.Fatalf("guest listing: %d rows, total %d (%v)", len(rows), total, err)
	}
	checkIDs(rows, []int64{10, 30})
	checkIDs(rows[1].Children, []int64{31})
	for _, item := range []SwitchMetadata{rows[0], rows[1], rows[1].Children[0]} {
		if item.Notify != nil || item.ControlMetadata != nil {
			t.Fatalf("restricted metadata leaked for switch %d", item.ID)
		}
	}
	q.Limit, q.Offset = 1, 1
	q.Search = []listquery.SearchTerm{{Field: "name", Method: "starts", Value: "d"}}
	rows, total, err = s.ListSwitches(ctx, guest, q)
	if err != nil || total != 2 || len(rows) != 1 {
		t.Fatalf("guest filtered page: %d rows, total %d (%v)", len(rows), total, err)
	}
	checkIDs(rows, []int64{30})
	checkIDs(rows[0].Children, []int64{31})
	for _, tc := range []struct {
		principal Principal
		want      []int64
	}{
		{owner, []int64{10, 11, 12, 13, 30, 45, 46}},
		{admin, []int64{10, 11, 12, 13, 30, 45, 46, 50}},
	} {
		rows, total, err = s.ListSwitches(ctx, tc.principal, RuntimeQuery{Limit: 25})
		if err != nil || total != len(tc.want) {
			t.Fatalf("privileged listing: total %d (%v)", total, err)
		}
		checkIDs(rows, tc.want)
		checkIDs(rows[4].Children, []int64{31, 32, 33})
		if rows[0].Notify == nil || !strings.Contains(string(rows[0].ControlMetadata), "owner only") {
			t.Fatal("full projection missing for owner or admin")
		}
	}
	rows, err = s.GetSwitches(ctx, guest, []int64{31, 10})
	if err != nil {
		t.Fatal(err)
	}
	checkIDs(rows, []int64{31, 10})
	rows, err = s.GetSwitches(ctx, guest, []int64{30})
	if err != nil || len(rows) != 1 || rows[0].Notify != nil || rows[0].ControlMetadata != nil {
		t.Fatalf("single invited switch: %+v, %v", rows, err)
	}
	checkIDs(rows[0].Children, []int64{31})
	mysqlExec(t, db, `CREATE TABLE sharings (id INT PRIMARY KEY, type VARCHAR(16), device_type VARCHAR(16), device_id INT, filename VARCHAR(255))`)
	mysqlExec(t, db, `INSERT INTO sharings VALUES (7,'device_use','switches',30,NULL)`)
	mysqlExec(t, db, `UPDATE switches SET enabled=0, last_used=77, last_used_by=1, state=1 WHERE id=30`)
	if _, err := s.GetSwitches(ctx, guest, []int64{30}); err != ErrSwitchNotFound {
		t.Fatalf("disabled invited switch: %v", err)
	}
	scope := ShareScope{Type: "device_use", DeviceType: "switches", DeviceID: 30}
	if err := s.CheckShareAccess(ctx, 7, scope); err != nil {
		t.Fatal(err)
	}
	shared, err := s.ReadSharedSwitch(ctx, scope.DeviceID)
	if err != nil || shared.ID != 30 || shared.Enabled != 0 || shared.State != 1 || shared.LastUsed != nil || shared.LastUsedBy != nil || shared.Notify != nil || shared.ControlMetadata != nil || shared.Children != nil {
		t.Fatalf("share projection: %+v, %v", shared, err)
	}
	scope.DeviceID = 31
	if err := s.CheckShareAccess(ctx, 7, scope); err != ErrShareNotFound {
		t.Fatalf("parent grant cannot authorize a child: %v", err)
	}
	for _, denied := range []int64{11, 12, 13, 32, 33, 40, 41, 42, 43, 44, 45, 46, 50, 999} {
		if rows, err := s.GetSwitches(ctx, guest, []int64{10, denied}); rows != nil || !errors.Is(err, ErrSwitchNotFound) {
			t.Errorf("guest bulk must fail closed for %d; got %d rows (%v)", denied, len(rows), err)
		}
	}
}

func TestReadSharedSwitch(t *testing.T) {
	const projection = `SELECT id, owner, name, enabled, control_protocol, state, state_updated_at, updated_at, added_at FROM switches WHERE id = ?`
	q := step{kind: "query", query: projection, args: []any{int64(42)}}
	if _, err := testStore(t, q).ReadSharedSwitch(context.Background(), 42); !errors.Is(err, ErrSwitchNotFound) {
		t.Fatalf("missing: %v", err)
	}
	q.data = [][]driver.Value{{int64(42), int64(9), "Door", int64(0), "ufanet-smart-home", int64(1), int64(6), int64(5), int64(4)}}
	row, err := testStore(t, q).ReadSharedSwitch(context.Background(), 42)
	if err != nil || row.ID != 42 || row.State != 1 || row.StateUpdatedAt != 6 || row.Notify != nil || row.ControlMetadata != nil || row.Children != nil || row.LastUsed != nil || row.LastUsedBy != nil {
		t.Fatalf("shared row: %+v (%v)", row, err)
	}
}
