package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"

	"github.com/go-sql-driver/mysql"
)

func TestMotionEventDeleteGuards(t *testing.T) {
	p := Principal{UserID: 7, SessionID: 1, Role: "user"}
	for _, tc := range []struct {
		p     Principal
		id    int64
		token string
		want  error
	}{
		{Principal{}, 1, strings.Repeat("a", 43), ErrTokenInvalid},
		{p, 1, "", ErrTokenInvalid},
		{p, 0, strings.Repeat("a", 43), ErrMotionEventNotFound},
		{p, 1, strings.Repeat("a", 43), ErrNoDB},
	} {
		if err := (Store{}).DeleteMotionEvent(t.Context(), tc.p, tc.id, tc.token, "ua"); err != tc.want {
			t.Fatalf("got %v want %v", err, tc.want)
		}
	}
}

func testMotionEventDeleteMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	p := privateMutationSchema(t, db)
	p.SessionID = 1
	token := strings.Repeat("a", 43)
	s := Store{DB: db}
	exec := func(q string, args ...any) { t.Helper(); mysqlExec(t, db, q, args...) }
	exec(`CREATE TABLE sessions (id INT PRIMARY KEY, uid INT NOT NULL, token_hash VARCHAR(64) UNIQUE, ua VARCHAR(64), last_seen BIGINT NOT NULL)`)
	exec(`INSERT INTO sessions VALUES (1,7,SHA2(?,256),'ua',UNIX_TIMESTAMP())`, token)
	exec(`INSERT INTO cams (id,owner,port,username,password,updated_at,added_at) VALUES (10,7,0,'','',1,1)`)
	exec(`INSERT INTO motion_events (id,cam_id,detected_at,object_type,confidence,object_size,photo_filename,notified_user_ids) VALUES
 (5000000000,10,1,'cat',1,1,'','[]'),(2,10,2,'dog',1,1,'','[]')`)
	check := func(id int64, want error) {
		t.Helper()
		if err := s.DeleteMotionEvent(ctx, p, id, token, "ua"); err != want {
			t.Fatalf("delete %d: got %v want %v", id, err, want)
		}
	}
	check(3, ErrMotionEventNotFound)
	for _, change := range []string{"token_hash=NULL", "token_hash=UPPER(token_hash)", "ua='UA'", "last_seen=1", "last_seen=UNIX_TIMESTAMP()+600", "uid=8"} {
		exec(`UPDATE sessions SET ` + change)
		check(2, ErrTokenInvalid)
		exec(`UPDATE sessions SET token_hash=SHA2(?,256),ua='ua',last_seen=UNIX_TIMESTAMP(),uid=7`, token)
	}
	p.Role = "admin"
	check(2, ErrTokenInvalid)
	p.Role = "user"
	exec(`UPDATE cams SET owner=8`)
	check(2, ErrForbidden)
	exec(`UPDATE cams SET owner=7`)
	for _, change := range []string{"photo_filename=' '", "photo_filename='a.jpg'", "photo_key=''", "photo_key='motion/10/a'", "photo_state='uploading'", "photo_state='failed'", "photo_state='ready'", "notified_user_ids=NULL", "notified_user_ids='[7]'", "notified_user_ids='[] '", "notified_user_ids='bad'"} {
		exec(`UPDATE motion_events SET ` + change + ` WHERE id=2`)
		check(2, ErrMotionEventDeleteLocked)
		exec(`UPDATE motion_events SET photo_filename='',photo_key=NULL,photo_state=NULL,notified_user_ids='[]' WHERE id=2`)
	}
	for _, pair := range [][2]string{
		{`INSERT INTO global_settings VALUES ('CLUSTER_ENABLED','true')`, `DELETE FROM global_settings`},
		{`UPDATE cams SET enabled=1`, `UPDATE cams SET enabled=0`},
		{`INSERT INTO assignments (resource_id,` + "`function`" + `) VALUES (10,'motion')`, `DELETE FROM assignments`},
		{`UPDATE motion_events SET photo_state='uploading' WHERE id=5000000000`, `UPDATE motion_events SET photo_state=NULL`},
		{`INSERT INTO push_settings (user_id,device_type,device_id,motion_detection_enabled,created_at,updated_at) VALUES (7,'cams',10,1,1,1)`, `DELETE FROM push_settings`},
		{`INSERT INTO notification_jobs (kind,device_type,device_id,message,available_at,created_at,updated_at,state) VALUES ('motion','cams',10,'',1,1,1,'sent')`, `DELETE FROM notification_jobs`},
		{`INSERT INTO notification_jobs (kind,message,available_at,created_at,updated_at) VALUES ('motion','',1,1,1)`, `DELETE FROM notification_jobs`},
	} {
		exec(pair[0])
		check(2, ErrMotionEventDeleteLocked)
		exec(pair[1])
	}
	mysqlWant(t, db, `SELECT COUNT(*) FROM motion_events`, "2")
	// An uncommitted enqueue must not look like an empty queue.
	db.SetMaxOpenConns(2)
	holder, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Rollback()
	if _, err := holder.ExecContext(ctx, `INSERT INTO notification_jobs (kind,message,available_at,created_at,updated_at) VALUES ('motion','',1,1,1)`); err != nil {
		t.Fatal(err)
	}
	exec(`SET SESSION innodb_lock_wait_timeout=1`)
	var lockErr *mysql.MySQLError
	if err := s.DeleteMotionEvent(ctx, p, 5000000000, token, "ua"); !errors.As(err, &lockErr) || lockErr.Number != 1205 {
		t.Fatalf("contended job: %v", err)
	}
	if err := holder.Rollback(); err != nil {
		t.Fatal(err)
	}
	check(5000000000, nil)
	check(5000000000, ErrMotionEventNotFound)
	exec(`UPDATE users SET role='admin' WHERE id=7`)
	exec(`UPDATE cams SET owner=8`)
	p.Role = "admin"
	check(2, nil)
	mysqlWant(t, db, `SELECT COUNT(*) FROM motion_events`, "0")
	mysqlWant(t, db, `SELECT owner FROM cams WHERE id=10`, "8")
	exec(`INSERT INTO motion_events (id,cam_id,detected_at,object_type,confidence,object_size,photo_filename,notified_user_ids) VALUES (3,10,1,'cat',1,1,'','[]')`)
	exec(`DROP TABLE notification_jobs`)
	if err := s.DeleteMotionEvent(ctx, p, 3, token, "ua"); err == nil {
		t.Fatal("missing dependency table permitted delete")
	}
	mysqlWant(t, db, `SELECT id FROM motion_events`, "3")
}
