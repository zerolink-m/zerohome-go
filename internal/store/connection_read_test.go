package store

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/cursedapi-go/filtering"
	"github.com/zerolink-m/zerohome-go/internal/listquery"
)

func TestConnectionReadQueryValidation(t *testing.T) {
	ctx := context.Background()
	p := Principal{UserID: 2, Role: "user"}
	for _, tc := range []struct {
		q    RuntimeQuery
		want error
	}{
		{RuntimeQuery{}, ErrInvalidPage},
		{RuntimeQuery{Limit: 25, Sort: []filtering.SortTerm{{Field: "meta"}}}, ErrInvalidSort},
		{RuntimeQuery{Limit: 25, Search: []listquery.SearchTerm{{Field: "last_sync_error", Method: "include", Value: "x"}}}, ErrInvalidSearch},
	} {
		if _, _, err := (Store{}).ListConnections(ctx, p, tc.q, nil); !errors.Is(err, tc.want) {
			t.Errorf("query %+v: got %v, want %v", tc.q, err, tc.want)
		}
	}
	if err := (Store{}).CheckConnectionDiscovery(ctx, Principal{Role: "admin"}, 1); !errors.Is(err, ErrForbidden) {
		t.Fatalf("anonymous discovery: %v", err)
	}
	if err := (Store{}).CheckConnectionDiscovery(ctx, p, 1); !errors.Is(err, ErrNoDB) {
		t.Fatalf("discovery without database: %v", err)
	}
	if _, err := (Store{}).GetConnections(ctx, Principal{Role: "admin"}, []int64{1}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("anonymous administrator: %v", err)
	}
	if _, err := (Store{}).GetConnections(ctx, p, make([]int64, 51)); !errors.Is(err, ErrInvalidPage) {
		t.Fatalf("bulk limit: %v", err)
	}
	for _, expr := range []string{"uid == 1", "enabled IN [1]", "name IS NULL", "meta == 'secret'", "last_sync_error == 'secret'"} {
		if _, err := ParseConnectionFilter([]string{base64.RawURLEncoding.EncodeToString([]byte(expr))}); err == nil {
			t.Errorf("filter accepted %q", expr)
		}
	}
}

// Uses a dedicated connection with temporary tables; no application tables are modified.
func TestConnectionReadMySQL(t *testing.T) {
	dsn := os.Getenv("ZEROHOME_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set ZEROHOME_TEST_MYSQL_DSN to run against disposable MySQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	setupConnectionMySQL(t, ctx, db)
	testConnectionReadMySQL(t, ctx, db)
}

func setupConnectionMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	db.SetMaxOpenConns(1)
	for _, stmt := range []string{
		`CREATE TEMPORARY TABLE invitations (device_type VARCHAR(16), device_id INT, status VARCHAR(16), email VARCHAR(255), recipient_id INT)`,
		`CREATE TEMPORARY TABLE connections (id INT PRIMARY KEY, uid INT NOT NULL, provider VARCHAR(64) NOT NULL,
			name VARCHAR(255) NOT NULL, enabled SMALLINT NOT NULL, status VARCHAR(32) NOT NULL DEFAULT 'ok',
			last_checked_at BIGINT, last_synced_at BIGINT, added_at BIGINT NOT NULL DEFAULT 10, updated_at BIGINT NOT NULL DEFAULT 20,
			meta JSON NOT NULL, last_sync_error TEXT)`,
		`INSERT INTO connections (id,uid,provider,name,enabled,meta,last_sync_error) VALUES
			(1,1,'tuya_cloud','A%_Guest',1,'{"access_id":"aid","access_secret":"tuya-secret","tuya_uid":123}','tuya-detail'),
			(2,1,'ufanet-smart-home','disabled',0,'{"contract":"00123","password":"ufanet-password"}','ufanet-detail'),
			(3,1,'ufanet-smart-home','pending',1,'{}',NULL),
			(4,1,'ufanet-smart-home','wrong type',1,'{}',NULL),
			(5,1,'ufanet-smart-home','no recipient',1,'{}',NULL),
			(6,1,'ufanet-smart-home','wrong recipient',1,'{}',NULL),
			(7,2,'ufanet-smart-home','mine disabled',0,'{"contract":"own-account"}',NULL),
			(8,3,'other','uninvited',1,'{"access_secret":"hidden-value"}',NULL),
			(9,1,'ufanet-smart-home','A%_Second',1,'{"contract":"secret-account"}','ufanet-detail')`,
		`INSERT INTO invitations VALUES ('connections',1,'accepted','old@example.test',2),
			('connections',1,'accepted','different@example.test',2),('connections',2,'accepted','old@example.test',2),
			('connections',3,'pending','guest@example.test',2),('cams',4,'accepted','guest@example.test',2),
			('connections',5,'accepted','guest@example.test',NULL),('connections',6,'accepted','guest@example.test',3),
			('connections',9,'accepted','old@example.test',2)`,
	} {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
}

func testConnectionReadMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	s := Store{DB: db}
	guest := Principal{UserID: 2, Role: "user"}
	owner := Principal{UserID: 1, Role: "user"}
	admin := Principal{UserID: 4, Role: "admin"}
	idsOf := func(rows []ConnectionMetadata) []int64 {
		ids := make([]int64, 0, len(rows))
		for _, row := range rows {
			ids = append(ids, row.ID)
		}
		return ids
	}
	for _, tc := range []struct {
		p   Principal
		ids []int64
	}{{guest, []int64{1, 7, 9}}, {owner, []int64{1, 2, 3, 4, 5, 6, 9}}, {admin, []int64{1, 2, 3, 4, 5, 6, 7, 8, 9}}} {
		for id := int64(1); id <= 10; id++ {
			var want error = ErrConnectionNotFound
			if slices.Contains(tc.ids, id) {
				want = nil
			}
			if err := s.CheckConnectionDiscovery(ctx, tc.p, id); !errors.Is(err, want) {
				t.Fatalf("discovery for %+v, id %d: got %v, want %v", tc.p, id, err, want)
			}
		}
		rows, total, err := s.ListConnections(ctx, tc.p, RuntimeQuery{Limit: 25}, nil)
		if err != nil || total != len(tc.ids) || !slices.Equal(idsOf(rows), tc.ids) {
			t.Fatalf("list for principal %+v: got %v/%d, %v; want %v", tc.p, idsOf(rows), total, err, tc.ids)
		}
	}
	for _, missing := range []int64{2, 3, 4, 5, 6, 8, 101} {
		if rows, err := s.GetConnections(ctx, guest, []int64{1, missing}); !errors.Is(err, ErrConnectionNotFound) || rows != nil {
			t.Fatalf("bulk with invisible ID %d: got %v / %v", missing, idsOf(rows), err)
		}
	}
	rows, err := s.GetConnections(ctx, guest, []int64{9, 7, 1})
	if err != nil || !slices.Equal(idsOf(rows), []int64{9, 7, 1}) || len(rows[0].Meta) != 0 || rows[0].LastSyncError != nil ||
		len(rows[2].Meta) != 0 || rows[2].LastSyncError != nil || string(rows[1].Meta["contract"]) != `"own-account"` {
		t.Fatalf("bulk projection or order: %v / %v", idsOf(rows), err)
	}
	for _, p := range []Principal{owner, admin} {
		rows, err := s.GetConnections(ctx, p, []int64{2, 1})
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(rows)
		if err != nil || !strings.Contains(string(raw), `"tuya_uid":123`) || !strings.Contains(string(raw), `"contract":"00123"`) ||
			!strings.Contains(string(raw), `"last_sync_error":"tuya-detail"`) || strings.Contains(string(raw), "secret") || strings.Contains(string(raw), "password") {
			t.Fatal("owner/admin did not receive expected redacted identifiers and sync error")
		}
	}
	filter, err := ParseConnectionFilter([]string{base64.RawURLEncoding.EncodeToString([]byte("(id IN [1, 2, 7, 9] AND NOT name STARTS_WITH 'a') OR id == 8"))})
	if err != nil {
		t.Fatal(err)
	}
	rows, total, err := s.ListConnections(ctx, guest, RuntimeQuery{Limit: 25}, filter)
	if err != nil || total != 3 || !slices.Equal(idsOf(rows), []int64{1, 7, 9}) {
		t.Fatalf("filter escaped visibility scope: %v/%d, %v", idsOf(rows), total, err)
	}
	q := RuntimeQuery{Limit: 1, Offset: 1, Sort: []filtering.SortTerm{{Field: "id", Desc: true}},
		Search: []listquery.SearchTerm{{Field: "name", Method: "starts", Value: "A%_"}}}
	rows, total, err = s.ListConnections(ctx, guest, q, filter)
	if err != nil || total != 2 || !slices.Equal(idsOf(rows), []int64{1}) || len(rows[0].Meta) != 0 {
		t.Fatalf("scoped filtered page: %v/%d, %v", idsOf(rows), total, err)
	}
	q.Offset = 3
	rows, total, err = s.ListConnections(ctx, guest, q, filter)
	if err != nil || total != 2 || len(rows) != 0 {
		t.Fatalf("empty filtered page: %v/%d, %v", idsOf(rows), total, err)
	}
}

func testConnectionPatchMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	setupConnectionMySQL(t, ctx, db)
	s := Store{DB: db}
	guest := Principal{UserID: 2, Role: "user"}
	admin := Principal{UserID: 4, Role: "admin"}
	edit := func(id int64, name string) ConnectionEdit {
		return ConnectionEdit{ID: id, Patch: ConnectionPatch{Name: &name}}
	}
	now := time.Unix(99, 0)
	edits := []ConnectionEdit{edit(7, "changed"), edit(1, "invited"), edit(8, "hidden")}
	if got, err := s.PatchConnections(ctx, guest, edits, false, now); err != ErrConnectionNotManageable || got != nil {
		t.Fatalf("atomic invited edit: %+v, %v", got, err)
	}
	mysqlWant(t, db, `SELECT CONCAT(name,':',updated_at) FROM connections WHERE id=7`, "mine disabled:20")
	got, err := s.PatchConnections(ctx, guest, edits, true, now)
	if err != nil || len(got) != 3 || !got[0].Changed || got[0].Connection.Name != "changed" || got[0].Connection.UpdatedAt != 99 ||
		got[1].Err != ErrConnectionNotManageable || got[2].Err != ErrConnectionNotFound || got[1].Connection.ID != 0 || got[2].Connection.ID != 0 {
		t.Fatalf("partial edits: %+v, %v", got, err)
	}
	mysqlWant(t, db, `SELECT GROUP_CONCAT(id ORDER BY id) FROM connections WHERE updated_at=99`, "7")
	got, err = s.PatchConnections(ctx, admin, []ConnectionEdit{edit(8, "admin"), edit(7, "changed"), edit(1, "renamed")}, false, time.Unix(101, 0))
	if err != nil || len(got) != 3 || got[0].Connection.ID != 8 || got[1].Changed || got[1].Connection.UpdatedAt != 99 ||
		got[2].Connection.ID != 1 || got[2].Connection.Meta["access_secret"] != nil || string(got[2].Connection.Meta["access_id"]) != `"aid"` {
		t.Fatalf("admin edits: %+v, %v", got, err)
	}
	mysqlWant(t, db, `SELECT meta->>'$.access_secret' FROM connections WHERE id=1 AND name='renamed'`, "tuya-secret")

	// A failed projection after both writes must roll back even in partial mode.
	mysqlExec(t, db, `UPDATE connections SET meta='[]' WHERE id=8`)
	got, err = s.PatchConnections(ctx, admin, []ConnectionEdit{edit(1, "first"), edit(8, "second")}, true, now)
	if err != Error("invalid stored connection metadata") || got != nil {
		t.Fatalf("projection failure: %+v, %v", got, err)
	}
	mysqlWant(t, db, `SELECT GROUP_CONCAT(name ORDER BY id) FROM connections WHERE updated_at=101`, "renamed,admin")
}
