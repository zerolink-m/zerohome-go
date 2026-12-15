package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"
	"time"
)

func TestCleanupExpiredSessions(t *testing.T) {
	now := time.Unix(1800000000, 900000000)
	setting := func(key, value string) step {
		s := step{kind: "query", query: cleanupSettingSQL, args: []any{key}}
		if value != "" {
			s.data = [][]driver.Value{{key, []byte(value)}}
		}
		return s
	}
	cluster := func(value string) step { return setting("CLUSTER_ENABLED", value) }
	cleanup := func(value string) step { return setting("SESSION_CLEANUP_ENABLED", value) }
	batch := step{kind: "exec", query: `DELETE FROM sessions WHERE last_seen <= ? ORDER BY last_seen, id LIMIT 500`, args: []any{int64(1800000000 - 30*86400)}, affected: 500}
	failure := errors.New("synthetic failure")
	failedBatch := batch
	failedBatch.err = failure
	failedRead := cleanup("")
	failedRead.err = failure
	rollback := step{kind: "rollback"}
	for _, tc := range []struct {
		name  string
		steps []step
		want  error
	}{
		{"cluster", []step{cluster("true"), rollback}, nil},
		{"unknown cluster", []step{cluster(""), rollback}, nil},
		{"missing flag", []step{cluster("false"), cleanup(""), rollback}, nil},
		{"disabled", []step{cluster("false"), cleanup("false"), rollback}, nil},
		{"string not boolean", []step{cluster("false"), cleanup(`"true"`), rollback}, nil},
		{"read failure", []step{cluster("false"), failedRead, rollback}, failure},
		{"delete failure", []step{cluster("false"), cleanup("true"), failedBatch, rollback}, failure},
		{"one full batch", []step{cluster("false"), cleanup("true"), batch, {kind: "commit"}}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testStore(t, append([]step{{kind: "begin"}}, tc.steps...)...)
			if err := s.CleanupExpiredSessions(t.Context(), now); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}

func TestCleanupNotificationJobs(t *testing.T) {
	setting := func(key, raw string) step {
		st := step{kind: "query", query: cleanupSettingSQL, args: []any{key}}
		if raw != "" {
			st.data = [][]driver.Value{{key, []byte(raw)}}
		}
		return st
	}
	cluster := setting("CLUSTER_ENABLED", "false")
	enabled := setting("NOTIFY_ENABLED", "true")
	const days = "NOTIFY_JOB_RETENTION_DAYS"
	batch := step{kind: "exec", query: cleanupNotificationsSQL, args: []any{int64(1800000000 - 7*86400)}, affected: 500}
	rollback := step{kind: "rollback"}
	commit := step{kind: "commit"}
	pass := func(want error, steps ...step) {
		t.Helper()
		s := testStore(t, append([]step{{kind: "begin"}}, steps...)...)
		if err := s.CleanupNotificationJobs(t.Context(), time.Unix(1800000000, 999)); !errors.Is(err, want) {
			t.Fatalf("got %v want %v", err, want)
		}
	}
	pass(nil, setting("CLUSTER_ENABLED", "true"), rollback)
	pass(nil, cluster, setting("NOTIFY_ENABLED", `"true"`), rollback)
	for _, raw := range []string{"", "null", "true", `"7"`, "7.0", "0", "-1", "9223372036854775807", "9223372036854775808"} {
		pass(nil, cluster, enabled, setting(days, raw), commit)
	}
	pass(nil, cluster, enabled, setting(days, "7"), batch, commit)
	batch.err = context.Canceled
	pass(context.Canceled, cluster, enabled, setting(days, "7"), batch, rollback)
}

func testNotificationCleanupMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	mysqlExec(t, db, "CREATE TABLE global_settings (`key` VARCHAR(64) PRIMARY KEY, value JSON NOT NULL)")
	mysqlExec(t, db, `INSERT INTO global_settings VALUES ('CLUSTER_ENABLED','false'),('NOTIFY_ENABLED','true'),('NOTIFY_JOB_RETENTION_DAYS','0')`)
	mysqlExec(t, db, `CREATE TABLE notification_jobs (id BIGINT PRIMARY KEY,state VARCHAR(16),updated_at BIGINT,available_at BIGINT,photo_key VARCHAR(64),INDEX(state,available_at))`)
	mysqlExec(t, db, `INSERT INTO notification_jobs WITH RECURSIVE seq(id) AS (SELECT 1 UNION ALL SELECT id+1 FROM seq WHERE id < 501)
 SELECT id,IF(id=501,'failed','sent'),IF(id=501,98,99),999999,'synthetic' FROM seq`)
	mysqlExec(t, db, `INSERT INTO notification_jobs VALUES (502,'pending',1,1,'p'),(503,'sending',1,1,'s'),(504,'retry',1,1,'r'),(505,'pending',1,999999,'backoff'),(506,'SENT',1,1,NULL),(507,'failed ',1,1,NULL),(508,'failed',100,1,NULL),(509,'sent',101,1,NULL),(510,'sent',0,1,NULL)`)
	pass := func(want string) {
		t.Helper()
		if err := (Store{DB: db}).CleanupNotificationJobs(ctx, time.Unix(100+86400, 0)); err != nil {
			t.Fatal(err)
		}
		mysqlWant(t, db, `SELECT CONCAT(COUNT(*),':',MIN(id)) FROM notification_jobs`, want)
	}
	pass("510:1")
	mysqlExec(t, db, "UPDATE global_settings SET value='1' WHERE `key`='NOTIFY_JOB_RETENTION_DAYS'")
	pass("10:500")
	pass("9:502")
	mysqlWant(t, db, `SELECT GROUP_CONCAT(id ORDER BY id) FROM notification_jobs`, "502,503,504,505,506,507,508,509,510")
}
