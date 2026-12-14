package httpapi

import (
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/zerolink-m/zerohome-go/internal/store"
	"github.com/zerolink-m/zerohome-go/internal/testmysql"
)

// ZEROHOME_STORE_TEST_MYSQLD=/absolute/path/to/mysqld go test -count=1 -run '^TestMotionEventDeleteMySQL$' ./internal/httpapi
func TestMotionEventDeleteMySQL(t *testing.T) {
	mysql := testmysql.Start(t)
	if _, err := mysql.Admin.ExecContext(t.Context(), `CREATE DATABASE motion_delete`); err != nil {
		t.Fatal(err)
	}
	db := mysql.Open(t, "motion_delete")
	// Keep the trigger's connection-local witness available after rollback.
	db.SetMaxOpenConns(1)
	exec := func(stmt string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(t.Context(), stmt, args...); err != nil {
			t.Fatal(err)
		}
	}
	ddl, err := os.ReadFile("../store/testdata/private_mutations.sql")
	if err != nil {
		t.Fatal(err)
	}
	for stmt := range strings.SplitSeq(string(ddl), ";") {
		if strings.TrimSpace(stmt) != "" {
			exec(stmt)
		}
	}
	owner, viewer := strings.Repeat("a", 43), strings.Repeat("b", 43)
	mismatch, future := strings.Repeat("c", 43), strings.Repeat("d", 43)
	exec(`INSERT INTO users (id,name,surname,email,password,role,updated_at,added_at) VALUES
	 (7,'A','B','owner@example.test','','user',1,1),(8,'C','D','viewer@example.test','','user',1,1)`)
	exec(`CREATE TABLE sessions (id INT PRIMARY KEY, uid INT NOT NULL, token_hash VARCHAR(64) UNIQUE,
	 ua VARCHAR(64) NOT NULL, last_seen BIGINT NOT NULL, updated_at BIGINT NOT NULL) ENGINE=InnoDB`)
	exec(`INSERT INTO sessions VALUES
	 (1,7,SHA2(?,256),'fixture',UNIX_TIMESTAMP(),1),(2,8,SHA2(?,256),'fixture',UNIX_TIMESTAMP(),1),
	 (3,7,SHA2(?,256),'other',UNIX_TIMESTAMP(),1),(4,7,SHA2(?,256),'fixture',UNIX_TIMESTAMP()+600,1)`, owner, viewer, mismatch, future)
	exec(`INSERT INTO cams (id,owner,port,username,password,updated_at,added_at) VALUES (10,7,0,'','',1,1)`)
	exec(`INSERT INTO invitations (email,invited_by,status,device_type,device_id,invited_at,recipient_id)
	 VALUES ('viewer@example.test',7,'accepted','cams',10,1,8)`)
	exec(`INSERT INTO push_settings (user_id,device_type,device_id,motion_detection_enabled,created_at,updated_at)
	 VALUES (7,'cams',10,0,1,1)`)
	exec(`INSERT INTO motion_events (id,cam_id,detected_at,object_type,confidence,object_size,photo_filename,photo_key,photo_state,notified_user_ids) VALUES
	 (5000000000,10,1,'dog',1,1,'',NULL,NULL,'[]'),(2,10,2,'cat',1,1,'cat.jpg','fixture-key','ready','[]'),
	 (3,10,3,'car',1,1,'',NULL,NULL,'[]')`)

	api := func(media MediaConfig) http.Handler {
		t.Helper()
		h, err := NewWithAccountsAndMedia("", store.Store{DB: db}, AuthConfig{}, media)
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	h := api(MediaConfig{})
	const target = "/v1/motion_events/5000000000"
	request := func(method, path, token string, status int, code string) map[string]any {
		t.Helper()
		r := httptest.NewRequest(method, path, nil)
		r.Header.Set("User-Agent", "fixture")
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if strings.Contains(w.Body.String(), "fixture-delete-failure") {
			t.Fatal("leaked database error")
		}
		return checkSessionItemEnvelope(t, w, status, code)
	}
	check := func(query string, args ...any) {
		t.Helper()
		var ok bool
		if err := db.QueryRowContext(t.Context(), query, args...).Scan(&ok); err != nil || !ok {
			t.Fatalf("fixture invariant failed: %s (%v)", query, err)
		}
	}
	checkRows := func(targetCount int) {
		t.Helper()
		check(`SELECT COUNT(*) = 2 + ? AND SUM(id=5000000000 AND cam_id=10 AND photo_filename='' AND photo_key IS NULL
		 AND photo_state IS NULL AND notified_user_ids='[]') = ?
		 AND SUM(id=2 AND cam_id=10 AND photo_filename='cat.jpg' AND photo_key='fixture-key' AND photo_state='ready')=1
		 AND SUM(id=3 AND cam_id=10 AND object_type='car' AND notified_user_ids='[]')=1 FROM motion_events`, targetCount, targetCount)
		check(`SELECT COUNT(*)=1 FROM cams WHERE id=10 AND owner=7 AND enabled=0 AND notify=0 AND record=0`)
		check(`SELECT COUNT(*)=1 FROM push_settings WHERE user_id=7 AND device_type='cams' AND device_id=10 AND motion_detection_enabled=0 AND updated_at=1`)
		check(`SELECT COUNT(*)=1 FROM invitations WHERE device_id=10 AND recipient_id=8 AND status='accepted'`)
	}

	request("DELETE", target, owner, 404, "217")
	h = api(MediaConfig{AllowQuiescentMotionEventDelete: true})
	request("DELETE", target, "", 401, "177")
	request("DELETE", target, mismatch, 401, "167")
	check(`SELECT COUNT(*)=3 AND SUM(id=3)=0 FROM sessions`)
	// Lookup accepts this bearer, but the locked session recheck must reject it.
	request("GET", target, future, 200, "000")
	request("DELETE", target, future, 401, "167")
	request("GET", target, viewer, 200, "000")
	request("DELETE", target, viewer, 403, "189")
	request("DELETE", "/v1/motion_events/2", owner, 423, "307")
	checkRows(1)

	// Even unrelated, terminal history without a device or photo blocks deletion.
	for _, state := range []string{"pending", "sent", "failed"} {
		exec(`INSERT INTO notification_jobs (id,kind,message,state,available_at,created_at,updated_at)
		 VALUES (1,'switch','untouched',?,1,1,1)`, state)
		request("DELETE", target, owner, 423, "307")
		check(`SELECT COUNT(*)=1 AND SUM(id=1 AND state=? AND message='untouched' AND attempts=0 AND updated_at=1)=1 FROM notification_jobs`, state)
		checkRows(1)
		exec(`DELETE FROM notification_jobs WHERE id=1`)
	}

	// Fail after the row change, not during preflight. The witness survives
	// rollback, but neither the delete nor the trigger's camera update may stick.
	exec(`CREATE TRIGGER reject_delete AFTER DELETE ON motion_events FOR EACH ROW BEGIN
	 SET @attempted = OLD.id;
	 UPDATE cams SET enabled=1 WHERE id=OLD.cam_id;
	 SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture-delete-failure'; END`)
	request("DELETE", target, owner, 500, "332")
	check(`SELECT @attempted=5000000000`)
	checkRows(1)
	exec(`DROP TRIGGER reject_delete`)
	env := request("DELETE", target, owner, 200, "009")
	assertSessionItemJSON(t, env["data"], `{"motion_event":{"id":5000000000}}`)
	checkRows(0)
	check(`SELECT COUNT(*)=0 FROM notification_jobs`)
	check(`SELECT COUNT(*)=3 AND SUM(id IN (1,2,4) AND ua='fixture')=3 FROM sessions`)
	request("GET", target, owner, 404, "215")
}
