package httpapi

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestCameraMetadataMySQL(t *testing.T) {
	f := newMutationFixture(t)
	h := f.api(MediaConfig{})
	request := func(method, path, token, body string, status int, code string) map[string]any {
		t.Helper()
		r := httptest.NewRequest(method, "/v1/cams"+path, strings.NewReader(body))
		r.Header.Set("User-Agent", "fixture")
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		env := checkSessionItemEnvelope(t, w, status, code)
		if status >= 400 {
			assertSessionItemJSON(t, env["data"], `{}`)
		} else if w.Header().Get("Cache-Control") != "private, no-store" {
			t.Fatal("cacheable camera response")
		}
		if token == f.guest || status >= 400 {
			for _, secret := range []string{"192.0.2.", "private-", "fixture-stream", "fixture-control"} {
				if strings.Contains(w.Body.String(), secret) {
					t.Fatalf("%s %s disclosed private data", method, path)
				}
			}
		}
		return env["data"].(map[string]any)
	}
	ownerRow := func(value any, name string) {
		t.Helper()
		cam := value.(map[string]any)
		if cam["id"] != float64(1) || cam["owner"] != float64(7) || cam["name"] != name ||
			cam["address"] != "192.0.2.1" || cam["path"] != "/private-path" || cam["password"] != " fixture-stream " ||
			cam["control_password"] != "fixture-control" || cam["control_port"] != float64(80) {
			t.Fatal("incorrect owner projection")
		}
	}
	guestRow := func(value any) {
		t.Helper()
		cam := value.(map[string]any)
		if cam["id"] != float64(1) || cam["owner"] != float64(7) || cam["name"] != "first" || cam["address"] != nil || cam["path"] != "" {
			t.Fatal("incorrect guest projection")
		}
		for _, key := range []string{"notify", "username", "password", "control_address", "control_port", "control_username", "control_password", "record_metadata"} {
			if _, present := cam[key]; present {
				t.Errorf("guest received %s", key)
			}
		}
	}

	first := strings.Replace(cameraCreateGood, `"path":null`, `"path":"/private-path"`, 1)
	ownerRow(request("POST", "", f.owner, `{"data":{"cam":`+first+`}}`, 201, "039")["cam"], "first")
	ownerRow(request("GET", "/1", f.owner, "", 200, "000")["cam"], "first")
	request("GET", "/1", f.guest, "", 404, "215")
	f.exec(`INSERT INTO invitations (email,invited_by,status,device_type,device_id,invited_at,recipient_id)
	 VALUES ('guest@example.test',7,'accepted','cams',1,1,8)`)
	f.exec(`UPDATE cams SET control_username='private-user', control_address='192.0.2.2', record_metadata=JSON_OBJECT('key','private-record') WHERE id=1`)
	guestRow(request("GET", "/1", f.guest, "", 200, "000")["cam"])
	guestRow(request("GET", "/bulk/1", f.guest, "", 200, "000")["cams"].([]any)[0])
	guestRow(request("GET", "", f.guest, "", 200, "000")["cams"].([]any)[0])
	f.exec(`UPDATE cams SET record_metadata=NULL WHERE id=1`)

	// A second insert failure must undo the first even with partial validation enabled.
	f.exec(`CREATE TRIGGER reject_camera BEFORE INSERT ON cams FOR EACH ROW BEGIN
	 IF NEW.name='reject' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='private-insert'; END IF; END`)
	bulk := `{"data":{"cams":[` + cameraCreateGood + `,` + strings.Replace(cameraCreateGood, "first", "reject", 1) + `]}}`
	request("POST", "/bulk?partial_allowed=true", f.owner, bulk, 500, "332")
	f.check(`SELECT COUNT(*)=1 AND MIN(id)=1 FROM cams`)
	f.exec(`INSERT INTO cams (id,owner,name,port,username,password,updated_at,added_at) VALUES
	 (10,7,'other',554,'','',1,1),(11,8,'foreign',554,'','',1,1)`)

	const rename = `{"data":{"cam":{"name":"front"}}}`
	request("PATCH", "/1", f.guest, rename, 403, "189")
	request("PATCH", "/11", f.owner, rename, 404, "215")
	f.check(`SELECT name='first' FROM cams WHERE id=1`)
	ownerRow(request("PATCH", "/1", f.owner, rename, 200, "002")["cam"], "front")
	const edits = `{"data":{"cams":[{"name":"gate","enabled":0},{"name":"rear"}]}}`
	request("PATCH", "/bulk/1,11", f.owner, edits, 404, "215")
	f.check(`SELECT name='front' AND enabled=1 FROM cams WHERE id=1`)
	f.check(`SELECT owner=8 AND name='foreign' AND updated_at=1 FROM cams WHERE id=11`)

	// A projection failure after both updates is never a partial success.
	f.exec(`UPDATE cams SET record_metadata=JSON_ARRAY('private-record') WHERE id=10`)
	request("PATCH", "/bulk/1,10?partial_allowed=true", f.owner, edits, 500, "332")
	f.check(`SELECT name='front' AND enabled=1 FROM cams WHERE id=1`)
	f.check(`SELECT name='other' AND updated_at=1 FROM cams WHERE id=10`)
	f.exec(`UPDATE cams SET record_metadata=NULL WHERE id=10`)

	request("DELETE", "/1", f.owner, "", 404, "217")
	h = f.api(MediaConfig{AllowQuiescentCameraDelete: true})
	request("DELETE", "/1", f.guest, "", 403, "189")
	request("DELETE", "/11", f.owner, "", 404, "215")
	request("DELETE", "/1", f.owner, "", 423, "307")
	rows := request("PATCH", "/bulk/1,10", f.owner, edits, 200, "002")["cams"].([]any)
	if len(rows) != 2 || rows[1].(map[string]any)["id"] != float64(10) || rows[1].(map[string]any)["name"] != "rear" {
		t.Fatal("unexpected bulk patch result")
	}
	ownerRow(rows[0], "gate")
	f.check(`SELECT name='gate' AND enabled=0 AND password=' fixture-stream ' FROM cams WHERE id=1`)
	f.check(`SELECT name='rear' FROM cams WHERE id=10`)
	request("GET", "/1", f.guest, "", 404, "215")

	f.exec(`INSERT INTO global_settings VALUES ('HLS_ENABLED','true')`)
	request("DELETE", "/1", f.owner, "", 423, "307")
	f.exec(`UPDATE global_settings SET value='false'`)
	f.exec(`INSERT INTO motion_events (cam_id,detected_at,object_type,confidence,object_size,photo_filename)
	 VALUES (10,1,'dog',1,1,'private-photo')`)
	request("DELETE", "/bulk/1,10", f.owner, "", 423, "307")
	f.check(`SELECT COUNT(*)=1 FROM motion_events WHERE cam_id=10`)
	f.exec(`INSERT INTO favorites (user_id,device_type,device_id,position,added_at) VALUES (7,'cams',1,1,1),(7,'switches',1,1,1)`)
	f.exec(`INSERT INTO sharings (uid,type,updated_at,added_at,device_type,device_id) VALUES (7,'stream',1,1,'cams',1)`)
	f.exec(`INSERT INTO user_tile_layout VALUES (7,'cams','cam:1',1)`)
	// Fail after metadata cleanup to exercise rollback of the dependent deletes.
	f.exec(`CREATE TRIGGER reject_delete BEFORE DELETE ON cams FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='private-delete'`)
	request("DELETE", "/1", f.owner, "", 500, "332")
	f.check(`SELECT COUNT(*)=3 FROM cams`)
	f.check(`SELECT (SELECT COUNT(*) FROM invitations)=1 AND (SELECT COUNT(*) FROM favorites)=2
	 AND (SELECT COUNT(*) FROM sharings)=1 AND (SELECT COUNT(*) FROM user_tile_layout)=1`)
	f.exec(`DROP TRIGGER reject_delete`)
	assertSessionItemJSON(t, request("DELETE", "/1", f.owner, "", 200, "009"), `{"cam":{"id":1}}`)
	request("GET", "/1", f.owner, "", 404, "215")
	f.check(`SELECT COUNT(*)=2 AND SUM(id IN (10,11))=2 FROM cams`)
	f.check(`SELECT NOT EXISTS(SELECT 1 FROM invitations) AND NOT EXISTS(SELECT 1 FROM sharings)
	 AND NOT EXISTS(SELECT 1 FROM user_tile_layout) AND COUNT(*)=1 AND MIN(device_type)='switches' FROM favorites`)
}
