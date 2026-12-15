package httpapi

import (
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/zerolink-m/zerohome-go/internal/store"
	"github.com/zerolink-m/zerohome-go/internal/testmysql"
)

type motionControlFixture struct {
	db           *sql.DB
	wantActive   string
	exec         func(string, ...any)
	owner, guest string
	enable       func(bool)
	request      func(string, string, int, string, bool, int)
}

func newMotionControlFixture(t *testing.T) *motionControlFixture {
	t.Helper()
	mysql := testmysql.Start(t)
	if _, err := mysql.Admin.ExecContext(t.Context(), `CREATE DATABASE camera_motion_http`); err != nil {
		t.Fatal(err)
	}
	db := mysql.Open(t, "camera_motion_http")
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
	owner, guest := strings.Repeat("a", 43), strings.Repeat("b", 43)
	exec(`INSERT INTO users (id,name,surname,email,password,role,updated_at,added_at,motion_detection_allowed) VALUES
	 (7,'A','B','owner@example.test','','user',1,1,1),(8,'C','D','guest@example.test','','user',1,1,1)`)
	exec(`CREATE TABLE sessions (id INT PRIMARY KEY, uid INT NOT NULL, token_hash VARCHAR(64) UNIQUE,
	 ua VARCHAR(64) NOT NULL, last_seen BIGINT NOT NULL, updated_at BIGINT NOT NULL) ENGINE=InnoDB`)
	exec(`INSERT INTO sessions VALUES (1,7,SHA2(?,256),'fixture',UNIX_TIMESTAMP(),1),
	 (2,8,SHA2(?,256),'fixture',UNIX_TIMESTAMP(),1)`, owner, guest)
	exec(`INSERT INTO cams (id,owner,port,username,password,updated_at,added_at,enabled,motion_paused) VALUES
	 (10,7,554,'','',1,1,1,0),(11,7,554,'','',1,1,1,1),(12,8,554,'','',1,1,1,0)`)
	exec(`INSERT INTO invitations (email,invited_by,status,device_type,device_id,invited_at,recipient_id)
	 VALUES ('guest@example.test',7,'accepted','cams',10,1,8)`)
	// Count even no-op updates so repeated commands must leave rows untouched.
	exec(`CREATE TABLE camera_updates (camera_id INT NOT NULL)`)
	exec(`CREATE TRIGGER count_camera_updates AFTER UPDATE ON cams FOR EACH ROW INSERT INTO camera_updates VALUES (NEW.id)`)

	f := &motionControlFixture{wantActive: "null", db: db, exec: exec, owner: owner, guest: guest}
	var h http.Handler
	f.enable = func(enabled bool) {
		t.Helper()
		media := MediaConfig{EnableCameraMotionControl: enabled}
		handler, err := NewWithAccountsAndMedia("", store.Store{DB: db}, AuthConfig{}, media)
		if err != nil {
			t.Fatal(err)
		}
		h = handler
	}
	f.request = func(action, token string, status int, code string, paused bool, writes int) {
		t.Helper()
		method := http.MethodPost
		if action == "status" {
			method = http.MethodGet
		}
		r := httptest.NewRequest(method, "/v1/cams/10/motion/"+action, nil)
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("User-Agent", "fixture")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		env := checkSessionItemEnvelope(t, w, status, code)
		if status == 200 {
			extra := ""
			if action == "status" {
				extra = `,"motion_active":` + f.wantActive
			}
			assertSessionItemJSON(t, env["data"], fmt.Sprintf(`{"cam":{"id":10,"motion_paused":%t%s}}`, paused, extra))
		} else if strings.Contains(w.Body.String(), "motion_paused") || strings.Contains(w.Body.String(), "motion_active") || strings.Contains(w.Body.String(), "SECRET") {
			t.Fatalf("%s disclosed intent on failure", action)
		}
		var ok bool
		err := db.QueryRowContext(t.Context(), `SELECT COUNT(*)=3 AND SUM(id=10 AND owner=7 AND motion_paused=?)=1
		 AND SUM(id=11 AND owner=7 AND motion_paused=1)=1 AND SUM(id=12 AND owner=8 AND motion_paused=0)=1
		 AND SUM(enabled=1 AND updated_at=1)=3 AND (SELECT COUNT(*) FROM camera_updates)=?
		 AND NOT EXISTS (SELECT 1 FROM camera_updates WHERE camera_id<>10) FROM cams`, paused, writes).Scan(&ok)
		if err != nil || !ok {
			t.Fatalf("after %s (%d): expected paused=%t and %d target-only writes: %v", action, status, paused, writes, err)
		}
	}
	return f
}

func TestCameraMotionControlMySQL(t *testing.T) {
	f := newMotionControlFixture(t)
	owner, guest, request := f.owner, f.guest, f.request
	f.enable(false)
	actions := []string{"status", "stop", "start"}
	for _, action := range actions {
		request(action, owner, 404, "217", false, 0)
	}
	f.enable(true)
	request("status", owner, 200, "000", false, 0)
	request("stop", owner, 200, "000", true, 1)
	request("stop", owner, 200, "000", true, 1)
	request("status", owner, 200, "000", true, 1)
	for _, action := range actions {
		request(action, guest, 404, "215", true, 1)
	}
	request("start", owner, 200, "000", false, 2)
	request("start", owner, 200, "000", false, 2)
	request("status", owner, 200, "000", false, 2)
	f.exec(`DELETE FROM sessions WHERE id=1`)
	for _, action := range actions {
		request(action, owner, 401, "167", false, 2)
	}
}

func TestCameraMotionControlActivityMySQL(t *testing.T) {
	f := newMotionControlFixture(t)
	f.enable(true)
	status := func(want string, paused bool, writes int) {
		t.Helper()
		f.wantActive = want
		f.request("status", f.owner, 200, "000", paused, writes)
	}
	f.exec("INSERT INTO assignments (`function`,resource_id,owner_node_id,holder,generation,updated_at,expires_at,motion_active) VALUES " + `
 ('ingest',10,'SECRET-node','SECRET-holder',1,UNIX_TIMESTAMP(),UNIX_TIMESTAMP()+600,1),
 ('motion',11,'SECRET-node','SECRET-holder',1,UNIX_TIMESTAMP(),UNIX_TIMESTAMP()+600,1)`)
	status("null", false, 0)
	f.exec(`UPDATE assignments SET resource_id=10 WHERE resource_id=11`)
	status("true", false, 0)
	f.request("status", f.guest, 404, "215", false, 0)
	f.request("stop", f.owner, 200, "000", true, 1)
	status("true", true, 1)
	f.exec(`UPDATE assignments SET motion_active=0`)
	status("false", true, 1)
	f.request("start", f.owner, 200, "000", false, 2)
	status("false", false, 2)
	for _, invalid := range []string{"expires_at=UNIX_TIMESTAMP()", "expires_at=UNIX_TIMESTAMP()-1", "holder=NULL", "owner_node_id=''", "generation=0", "motion_active=2", "updated_at=UNIX_TIMESTAMP()+60", "`function`='Motion'"} {
		f.exec("UPDATE assignments SET " + invalid + " WHERE `function`='motion'")
		status("null", false, 2)
		f.exec("UPDATE assignments SET `function`='motion', holder='SECRET-holder',owner_node_id='SECRET-node',generation=1, motion_active=1,updated_at=UNIX_TIMESTAMP(),expires_at=UNIX_TIMESTAMP()+600 WHERE `function`='motion'")
	}
	f.exec(`ALTER TABLE assignments DROP COLUMN motion_active`)
	status("null", false, 2)
	f.exec(`DROP TABLE assignments`)
	status("null", false, 2)
}
