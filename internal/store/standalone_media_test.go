package store

import (
	"context"
	"database/sql"
	"strings"
	"testing"
)

func TestStandaloneAllowlist(t *testing.T) {
	list, err := ParseStandaloneAllowlist("2:4,1:4")
	if err != nil || len(list) != 2 || list[0] != (StandaloneCamera{2, 4}) || list[1] != (StandaloneCamera{1, 4}) {
		t.Fatal("valid list rejected")
	}
	for _, raw := range []string{"", "1", "1:0", "-1:2", "1:2,", "1:2:3", " 1:2", "01:2", "+1:2", "1:2,1:3", "1:9223372036854775808", strings.Repeat("1:2,", MaxStandaloneCameras) + "2:3"} {
		if got, err := ParseStandaloneAllowlist(raw); got != nil || err != ErrStandaloneAllowlist {
			t.Fatal("invalid list accepted")
		}
	}
	for _, list := range [][]StandaloneCamera{nil, {{1, 0}}, {{0, 2}}, {{1, 2}, {1, 3}}, make([]StandaloneCamera, MaxStandaloneCameras+1)} {
		if got, err := (Store{}).ResolveStandaloneSources(t.Context(), list); got != nil || err != ErrStandaloneAllowlist {
			t.Fatal("invalid typed list reached database")
		}
	}
}

func testStandaloneMediaMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	s := Store{DB: db}
	list := []StandaloneCamera{{1, 4}, {2, 5}}
	exec := func(stmt string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, stmt, args...); err != nil {
			t.Fatal("fixture mutation failed")
		}
	}
	exec("CREATE TABLE global_settings (`key` VARCHAR(64), value JSON)")
	exec(`CREATE TABLE cams (id INT PRIMARY KEY, owner INT, enabled INT, connection_resource_id INT, protocol VARCHAR(20), address VARCHAR(255), port INT, path TEXT, username VARCHAR(255), password VARCHAR(255))`)
	exec(`INSERT INTO cams VALUES (1,4,1,NULL,'rtsp','first.invalid',554,'/live','',''),(2,5,1,NULL,'rtsp','second.invalid',8554,'/stream','fixture','initial')`)
	deny := func() {
		t.Helper()
		if got, err := s.ResolveStandaloneSources(ctx, list); got != nil || err != ErrStandaloneSource {
			t.Fatal("expected sanitized failure without partial results")
		}
	}
	deny()
	for _, mode := range []string{`true`, `null`, `0`, `"false"`, `{}`} {
		exec(`INSERT INTO global_settings VALUES ('CLUSTER_ENABLED',?)`, mode)
		deny()
		exec(`DELETE FROM global_settings`)
	}
	exec(`INSERT INTO global_settings VALUES ('CLUSTER_ENABLED','false')`)
	initial, err := s.ResolveStandaloneSources(ctx, list)
	if err != nil || len(initial) != 2 || initial[1].Address != "first.invalid" || initial[2].Port != 8554 {
		t.Fatal("valid snapshot unavailable")
	}
	check := func(want error) {
		t.Helper()
		if s.RevalidateStandaloneSource(ctx, list[1], initial[2]) != want {
			t.Fatal("unexpected restart decision")
		}
	}
	check(nil)
	exec(`UPDATE cams SET password='rotated' WHERE id=2`)
	check(ErrStandaloneSource)
	fresh, err := s.ResolveStandaloneSources(ctx, list)
	if err != nil || fresh[2].Password != "rotated" || s.RevalidateStandaloneSource(ctx, list[1], fresh[2]) != nil {
		t.Fatal("fresh binding rejected after rotation")
	}
	exec(`UPDATE cams SET password='initial' WHERE id=2`)
	for _, change := range []string{"owner=4", "enabled=0", "connection_resource_id=1", "protocol='RTSP'", "address=NULL", "address='bad@host'", "port=65536", "path='rtsp://other.invalid'", "path=REPEAT('a',16384)", "username=CHAR(0)"} {
		exec(`UPDATE cams SET ` + change + ` WHERE id=2`)
		deny()
		check(ErrStandaloneSource)
		exec(`UPDATE cams SET owner=5, enabled=1, connection_resource_id=NULL, protocol='rtsp', address='second.invalid', port=8554, path='/stream', username='fixture' WHERE id=2`)
		check(nil)
	}
	exec(`INSERT INTO global_settings VALUES ('CLUSTER_ENABLED','false')`)
	deny()
	exec(`DELETE FROM global_settings LIMIT 1`)
	exec(`UPDATE global_settings SET value='true'`)
	check(ErrStandaloneSource)
	exec(`UPDATE global_settings SET value='false'`)
	exec(`DELETE FROM cams WHERE id=2`)
	deny()
	check(ErrStandaloneSource)
	exec(`DROP TABLE cams`)
	deny()
}
