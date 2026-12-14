package store

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/testmysql"
)

func TestCameraMotionControlValidation(t *testing.T) {
	p := Principal{UserID: 7, SessionID: 1, Role: "user"}
	token := strings.Repeat("a", 43)
	for _, tc := range []struct {
		p     Principal
		id    int64
		token string
		want  error
	}{
		{Principal{SessionID: 1, Role: "admin"}, 10, token, ErrTokenInvalid},
		{Principal{UserID: 7, Role: "user"}, 10, token, ErrTokenInvalid},
		{Principal{UserID: 7, SessionID: 1, Role: "Admin"}, 10, token, ErrTokenInvalid},
		{p, 10, "bad", ErrTokenInvalid}, {p, 0, token, ErrCameraNotFound}, {p, 10, token, ErrNoDB},
	} {
		if paused, err := (Store{}).ReadCameraMotionPaused(t.Context(), tc.p, tc.id, tc.token, "ua"); paused || err != tc.want {
			t.Fatalf("read: %v, %v; want false, %v", paused, err, tc.want)
		}
		if err := (Store{}).SetCameraMotionPaused(t.Context(), tc.p, tc.id, tc.token, "ua", true); err != tc.want {
			t.Fatalf("set: %v; want %v", err, tc.want)
		}
	}
}

func TestCameraMotionControlMySQL(t *testing.T) {
	server := testmysql.Start(t)
	mysqlExec(t, server.Admin, `CREATE DATABASE motion_control`)
	db := server.Open(t, "motion_control")
	owner := privateMutationSchema(t, db)
	owner.SessionID = 1
	guest := Principal{UserID: 8, SessionID: 2, Role: "user"}
	admin := Principal{UserID: 9, SessionID: 3, Role: "admin"}
	token := strings.Repeat("a", 43)
	guestToken := strings.Repeat("b", 43)
	adminToken := strings.Repeat("c", 43)
	exec := func(q string, args ...any) { t.Helper(); mysqlExec(t, db, q, args...) }
	exec(`CREATE TABLE sessions (id INT PRIMARY KEY, uid INT NOT NULL, token_hash VARCHAR(64) UNIQUE, ua VARCHAR(64), last_seen BIGINT NOT NULL)`)
	exec(`INSERT INTO sessions VALUES (1,7,SHA2(?,256),'ua',UNIX_TIMESTAMP()),(2,8,SHA2(?,256),'ua',UNIX_TIMESTAMP()),(3,9,SHA2(?,256),'ua',UNIX_TIMESTAMP())`, token, guestToken, adminToken)
	exec(`UPDATE users SET motion_detection_allowed=1 WHERE id IN (7,8)`)
	exec(`INSERT INTO connections (id,uid,provider,name,meta,added_at,updated_at) VALUES (1,7,'tuya_cloud','Home','{}',1,1)`)
	exec(`INSERT INTO connection_resources (id,connection_id,external_id,resource_type,name,capabilities,attributes,available,first_seen_at,last_seen_at)
 VALUES (1,1,'door','camera','Door','{}','{}',1,1,1)`)
	exec(`INSERT INTO cams (id,owner,port,username,password,updated_at,added_at,enabled,connection_resource_id,motion_paused) VALUES
 (10,7,554,'','',1,1,1,NULL,0),(11,7,554,'','',1,1,1,1,0),(12,7,554,'','',1,1,0,NULL,0),(13,7,554,'','',1,1,1,NULL,2)`)
	exec(`INSERT INTO invitations (email,invited_by,status,device_type,device_id,invited_at,recipient_id) VALUES ('guest@example.test',7,'accepted','cams',10,1,8)`)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	s := Store{DB: db}
	deny := func(p Principal, id int64, tok string, want error) {
		t.Helper()
		if paused, err := s.ReadCameraMotionPaused(ctx, p, id, tok, "ua"); paused || err != want {
			t.Fatalf("read %d: %v, %v; want false, %v", id, paused, err, want)
		}
		if err := s.SetCameraMotionPaused(ctx, p, id, tok, "ua", true); err != want {
			t.Fatalf("set %d: %v; want %v", id, err, want)
		}
	}
	for _, id := range []int64{11, 12, 13, 14} {
		deny(owner, id, token, ErrCameraNotFound)
		deny(admin, id, adminToken, ErrCameraNotFound)
	}
	deny(guest, 10, guestToken, ErrCameraNotFound)
	deny(owner, 10, guestToken, ErrTokenInvalid)
	exec(`UPDATE users SET role='user' WHERE id=9`)
	deny(admin, 10, adminToken, ErrTokenInvalid)
	exec(`UPDATE users SET role='admin' WHERE id=9`)
	for _, change := range []string{"uid=8", "token_hash=NULL", "token_hash=UPPER(token_hash)", "ua='UA'", "last_seen=UNIX_TIMESTAMP()-2592000", "last_seen=UNIX_TIMESTAMP()+600"} {
		exec(`UPDATE sessions SET ` + change + ` WHERE id=1`)
		deny(owner, 10, token, ErrTokenInvalid)
		exec(`UPDATE sessions SET uid=7,token_hash=SHA2(?,256),ua='ua',last_seen=UNIX_TIMESTAMP() WHERE id=1`, token)
	}
	exec(`UPDATE users SET motion_detection_allowed=0 WHERE id=7`)
	deny(owner, 10, token, ErrCameraNotFound)
	deny(admin, 10, adminToken, ErrCameraNotFound)
	exec(`UPDATE users SET motion_detection_allowed=1 WHERE id=7`)
	mysqlWant(t, db, `SELECT GROUP_CONCAT(motion_paused ORDER BY id) FROM cams`, "0,0,0,2")
	for _, paused := range []bool{true, true, false, false} {
		actor, tok := owner, token
		if !paused {
			actor, tok = admin, adminToken
		}
		if err := s.SetCameraMotionPaused(ctx, actor, 10, tok, "ua", paused); err != nil {
			t.Fatal(err)
		}
		for _, reader := range []Principal{owner, admin} {
			readToken := token
			if reader == admin {
				readToken = adminToken
			}
			if got, err := s.ReadCameraMotionPaused(ctx, reader, 10, readToken, "ua"); err != nil || got != paused {
				t.Fatalf("read: %v, %v; want %v", got, err, paused)
			}
		}
	}
	mysqlWant(t, db, `SELECT CONCAT_WS(',',motion_paused,enabled,updated_at) FROM cams WHERE id=10`, "0,1,1")
	testCameraMotionTransfer(t, ctx, db, owner, token)
}

// A control request blocked behind an ownership transfer must see the new owner.
func testCameraMotionTransfer(t *testing.T, ctx context.Context, db *sql.DB, owner Principal, token string) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `UPDATE cams SET owner=8 WHERE id=10`); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- (Store{DB: db}).SetCameraMotionPaused(ctx, owner, 10, token, "ua", true) }()
	for {
		var waiting bool
		if err := db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM performance_schema.data_lock_waits)`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("control did not wait for transfer: %v", err)
		case <-time.After(10 * time.Millisecond):
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != ErrCameraNotFound {
		t.Fatalf("stale owner: %v", err)
	}
	mysqlWant(t, db, `SELECT motion_paused FROM cams WHERE id=10`, "0")
}
