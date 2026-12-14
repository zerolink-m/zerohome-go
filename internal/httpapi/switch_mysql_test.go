package httpapi

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/zerolink-m/zerohome-go/internal/store"
	"github.com/zerolink-m/zerohome-go/internal/testmysql"
)

type mutationFixture struct {
	owner, guest string
	exec, check  func(string, ...any)
	api          func(MediaConfig) http.Handler
	repo         store.Store
}

func newMutationFixture(t *testing.T) mutationFixture {
	t.Helper()
	mysql := testmysql.Start(t)
	if _, err := mysql.Admin.ExecContext(t.Context(), `CREATE DATABASE mutations`); err != nil {
		t.Fatal(err)
	}
	db := mysql.Open(t, "mutations")
	exec := func(stmt string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(t.Context(), stmt, args...); err != nil {
			t.Fatal(err)
		}
	}
	check := func(query string, args ...any) {
		t.Helper()
		var ok bool
		if err := db.QueryRowContext(t.Context(), query, args...).Scan(&ok); err != nil || !ok {
			t.Fatalf("fixture invariant failed: %s (%v)", query, err)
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
	exec(`INSERT INTO users (id,name,surname,email,password,role,updated_at,added_at,allow_tuya_local) VALUES
	 (7,'A','B','owner@example.test','','user',1,1,1),(8,'C','D','guest@example.test','','user',1,1,0)`)
	exec(`CREATE TABLE sessions (id INT PRIMARY KEY, uid INT NOT NULL, token_hash VARCHAR(64) UNIQUE,
	 ua VARCHAR(64) NOT NULL, last_seen BIGINT NOT NULL, updated_at BIGINT NOT NULL) ENGINE=InnoDB`)
	exec(`INSERT INTO sessions VALUES (1,7,SHA2(?,256),'fixture',UNIX_TIMESTAMP(),1),
	 (2,8,SHA2(?,256),'fixture',UNIX_TIMESTAMP(),1)`, owner, guest)

	repo := store.Store{DB: db}
	api := func(media MediaConfig) http.Handler {
		t.Helper()
		h, err := NewWithAccountsAndMedia("", repo, AuthConfig{}, media)
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	return mutationFixture{owner: owner, guest: guest, exec: exec, check: check, api: api, repo: repo}
}

// ZEROHOME_STORE_TEST_MYSQLD=/absolute/path/to/mysqld go test -count=1 -run '^TestManualSwitchMySQL$' ./internal/httpapi
func TestManualSwitchMySQL(t *testing.T) {
	f := newMutationFixture(t)
	owner, guest, exec, check, api := f.owner, f.guest, f.exec, f.check, f.api
	h := api(MediaConfig{})
	request := func(method, path, token, body string, status int, code string) map[string]any {
		t.Helper()
		r := httptest.NewRequest(method, "/v1/switches"+path, strings.NewReader(body))
		r.Header.Set("User-Agent", "fixture")
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		env := checkSessionItemEnvelope(t, w, status, code)
		if status >= 400 {
			assertSessionItemJSON(t, env["data"], `{}`)
		}
		return env["data"].(map[string]any)
	}

	const metadata = `{"device_id":"fixture","ip":"192.0.2.1","local_key":"synthetic","version":"3.3"}`
	create := func(fields string) int {
		t.Helper()
		body := `{"data":{"switch":{` + fields + `,"control_protocol":"tuya_local","control_metadata":` + metadata + `}}}`
		row := request("POST", "", owner, body, 201, "039")["switch"].(map[string]any)
		id := int(row["id"].(float64))
		if id <= 0 || row["owner"] != float64(7) || row["state"] != float64(0) || row["control_protocol"] != "tuya_local" {
			t.Fatalf("unexpected created switch: %v", row)
		}
		assertSessionItemJSON(t, row["control_metadata"], metadata)
		return id
	}
	other := create(`"name":"Hall"`)
	id := create(`"name":"Desk","enabled":1,"notify":1`)
	path := fmt.Sprintf("/%d", id)
	bulk := fmt.Sprintf("/bulk/%d,%d", id, other)
	check(`SELECT COUNT(*)=1 FROM switches WHERE id=? AND enabled=0 AND notify=0 AND state=0 AND added_by='user'`, other)
	request("DELETE", fmt.Sprintf("/%d", other), owner, "", 404, "217")
	request("DELETE", bulk, owner, "", 404, "217")
	h = api(MediaConfig{AllowQuiescentSwitchDelete: true})
	exec(`INSERT INTO invitations (email,invited_by,status,device_type,device_id,invited_at,recipient_id)
	 VALUES ('guest@example.test',7,'accepted','switches',?,1,8)`, id)
	read := request("GET", path, owner, "", 200, "000")["switch"].(map[string]any)
	assertSessionItemJSON(t, read["control_metadata"], metadata)
	visible := request("GET", path, guest, "", 200, "000")["switch"].(map[string]any)
	for _, key := range []string{"control_metadata", "notify"} {
		if _, present := visible[key]; present {
			t.Fatalf("guest received %s", key)
		}
	}
	if visible["name"] != "Desk" || visible["id"] != float64(id) {
		t.Fatalf("wrong guest switch: %v", visible)
	}
	const patch = `{"data":{"switches":[{"name":"Lamp","enabled":0,"notify":0},{"name":"Entry"}]}}`
	request("PATCH", bulk, guest, patch, 403, "189")
	request("DELETE", path, guest, "", 403, "189")
	request("DELETE", path, owner, "", 423, "307")
	check(`SELECT COUNT(*)=1 FROM switches WHERE id=? AND name='Desk' AND enabled=1 AND notify=1`, id)
	rows := request("PATCH", bulk, owner, patch, 200, "002")["switches"].([]any)
	if len(rows) != 2 || rows[0].(map[string]any)["id"] != float64(id) || rows[1].(map[string]any)["id"] != float64(other) {
		t.Fatalf("unexpected bulk order: %v", rows)
	}
	updated := request("GET", path, owner, "", 200, "000")["switch"].(map[string]any)
	if !reflect.DeepEqual(updated, rows[0]) || updated["name"] != "Lamp" || updated["enabled"] != float64(0) || updated["notify"] != float64(0) {
		t.Fatalf("bulk update and readback disagree: %v / %v", rows[0], updated)
	}
	assertSessionItemJSON(t, updated["control_metadata"], metadata)
	request("GET", path, guest, "", 404, "215")

	exec(`INSERT INTO favorites (user_id,device_type,device_id,position,added_at) VALUES (7,'switches',?,1,1),(7,'switches',?,2,1)`, id, other)
	exec(`INSERT INTO sharings (uid,type,updated_at,added_at,device_type,device_id) VALUES (7,'device_use',1,1,'switches',?)`, id)
	exec(`INSERT INTO user_tile_layout VALUES (7,'switches',CONCAT('switch:',?),1)`, id)
	exec(`INSERT INTO push_settings (user_id,device_type,device_id,created_at,updated_at) VALUES (7,'switches',?,1,1)`, id)
	checkTarget := func(count int) {
		t.Helper()
		check(`SELECT COUNT(*)=? FROM switches WHERE id=? AND owner=7 AND name='Lamp' AND enabled=0 AND notify=0 AND state=0`, count, id)
		for _, table := range []string{"invitations", "favorites", "sharings"} {
			check(`SELECT COUNT(*)=? FROM `+table+` WHERE device_type='switches' AND device_id=?`, count, id)
		}
		check(`SELECT COUNT(*)=? FROM user_tile_layout WHERE area='switches' AND tile_key=CONCAT('switch:',?)`, count, id)
		check(`SELECT COUNT(*)=1 FROM push_settings WHERE device_type='switches' AND device_id=?`, id)
		check(`SELECT COUNT(*)=1 FROM switches s JOIN favorites f ON f.device_id=s.id WHERE s.id=? AND s.name='Entry' AND f.device_type='switches'`, other)
	}
	// The self-referencing FK would otherwise cascade to this child.
	exec(`INSERT INTO connections (id,uid,provider,name,meta,enabled,added_at,updated_at) VALUES (1,7,'fixture','test','{}',0,1,1)`)
	exec(`INSERT INTO switches (owner,state_updated_at,updated_at,added_at,added_by,connection_id,external_id,parent,external_switch_channel)
	 VALUES (7,1,1,1,'auto',1,'fixture',?,'channel')`, id)
	request("DELETE", path, owner, "", 423, "307")
	checkTarget(1)
	check(`SELECT COUNT(*)=1 FROM switches WHERE parent=?`, id)
	exec(`DELETE FROM switches WHERE parent=?`, id)

	exec(`INSERT INTO notification_jobs (kind,device_type,device_id,message,state,available_at,created_at,updated_at)
	 VALUES ('switch','switches',?,'fixture','pending',1,1,1)`, id)
	request("DELETE", path, owner, "", 423, "307")
	checkTarget(1)
	check(`SELECT COUNT(*)=1 FROM notification_jobs WHERE device_id=? AND state='pending'`, id)
	exec(`UPDATE notification_jobs SET state='sent' WHERE device_id=?`, id)
	deleted := request("DELETE", path, owner, "", 200, "009")
	assertSessionItemJSON(t, deleted, fmt.Sprintf(`{"switch":{"id":%d}}`, id))
	checkTarget(0)
	check(`SELECT COUNT(*)=0 FROM switches WHERE id=?`, id)
	check(`SELECT COUNT(*)=1 FROM notification_jobs WHERE device_id=? AND state='sent'`, id)
	request("GET", path, owner, "", 404, "215")
}
