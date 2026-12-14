package httpapi

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

// ZEROHOME_STORE_TEST_MYSQLD=/absolute/path/to/mysqld go test -count=1 -run '^TestDisabledConnectionMySQL$' ./internal/httpapi
func TestDisabledConnectionMySQL(t *testing.T) {
	f := newMutationFixture(t)
	owner, foreign := f.owner, f.guest
	key := []byte(strings.Repeat("k", 32))
	t.Setenv("ZEROHOME_CONNECTION_KEY_HEX", hex.EncodeToString(key))
	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	box, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		t.Fatal(err)
	}

	h := f.api(MediaConfig{})
	request := func(method, path, token, body string, status int, code string) object {
		t.Helper()
		r := httptest.NewRequest(method, "/v1/connections"+path, strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("User-Agent", "fixture")
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		// Keep the three clients' write budgets independent.
		r.RemoteAddr = map[string]string{owner: "192.0.2.1:1234", foreign: "192.0.2.2:1234", "": "192.0.2.3:1234"}[token]
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		for _, marker := range []string{"hidden-value", "fixture-password", "access_secret", "password", "aes256gcm_v1", "fixture-failure", owner, foreign} {
			if strings.Contains(w.Body.String(), marker) || strings.Contains(fmt.Sprint(w.Header()), marker) {
				t.Fatalf("%s %s exposed private data", method, path)
			}
		}
		data := checkSessionItemEnvelope(t, w, status, code)["data"].(object)
		if status >= 400 {
			assertSessionItemJSON(t, data, `{}`)
		} else if w.Header().Get("Cache-Control") != "private, no-store" {
			t.Fatal("connection response was cacheable")
		}
		return data
	}

	// Check the public JSON separately from the authenticated, row-bound payload.
	sealed := make(map[int]string)
	verify := func(row object, provider, name, public, private string) int {
		t.Helper()
		id := int(row["id"].(float64))
		if id <= 0 || row["uid"] != float64(7) || row["provider"] != provider || row["name"] != name || row["enabled"] != float64(0) || row["status"] != "unknown" {
			t.Fatal("unexpected disabled connection projection")
		}
		assertSessionItemJSON(t, row["meta"], public)
		var raw []byte
		err := f.repo.DB.QueryRowContext(t.Context(), `SELECT k.credentials FROM connections c JOIN connection_credentials k ON k.connection_id=c.id
		 WHERE c.id=? AND c.uid=7 AND c.provider=? AND c.name=? AND c.enabled=0 AND c.status='unknown' AND c.sync_revision=0
		 AND c.last_checked_at IS NULL AND c.last_synced_at IS NULL AND c.last_sync_error IS NULL AND c.meta=CAST(? AS JSON)`, id, provider, name, public).Scan(&raw)
		if err != nil {
			t.Fatal(err)
		}
		var envelope map[string][]byte
		if json.Unmarshal(raw, &envelope) != nil || len(envelope) != 1 || strings.Contains(string(raw), "hidden-value") || strings.Contains(string(raw), "fixture-password") {
			t.Fatal("invalid credential envelope")
		}
		plain, err := box.Open(nil, nil, envelope["aes256gcm_v1"], []byte(fmt.Sprintf("connection:v1:7:%d:%s", id, provider)))
		var got, want object
		if err != nil || json.Unmarshal(plain, &got) != nil || json.Unmarshal([]byte(private), &want) != nil || !reflect.DeepEqual(got, want) {
			t.Fatal("credential authentication or round trip failed")
		}
		if prev, ok := sealed[id]; ok && prev != string(raw) {
			t.Fatal("credential ciphertext changed")
		}
		sealed[id] = string(raw)
		return id
	}
	const tuyaPublic = `{"endpoint":"eu","access_id":"aid","tuya_uid":"user"}`
	const tuyaPrivate = `{"endpoint":"eu","access_id":"aid","tuya_uid":"user","access_secret":"hidden-value"}`
	const tuya = `{"name":"Home","provider":"tuya_cloud","meta":` + tuyaPrivate + `,"enabled":0}`
	const single = `{"data":{"connection":` + tuya + `}}`
	const ufanetPrivate = `{"contract":"001","password":"fixture-password"}`
	const bulk = `{"data":{"connections":[` + tuya + `,{"name":"Door","provider":"ufanet-smart-home","meta":` + ufanetPrivate + `,"enabled":false}]}}`
	const rename = `{"data":{"connection":{"name":"Office"}}}`
	counts := func(n int) {
		t.Helper()
		f.check(`SELECT COUNT(*)=? FROM connections`, n)
		f.check(`SELECT COUNT(*)=? FROM connection_credentials`, n)
	}
	request("POST", "", "", single, 401, "177")
	request("POST", "/bulk", "", bulk, 401, "177")
	counts(0)
	created := request("POST", "", owner, single, 201, "039")["connection"].(object)
	id := verify(created, "tuya_cloud", "Home", tuyaPublic, tuyaPrivate)
	path := fmt.Sprintf("/%d", id)

	// Fail the second credential insert after the first complete pair was written.
	f.exec(`CREATE TRIGGER fail_insert BEFORE INSERT ON connection_credentials FOR EACH ROW BEGIN
	 IF EXISTS (SELECT 1 FROM connections WHERE id=NEW.connection_id AND provider='ufanet-smart-home') THEN
	 SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture-failure'; END IF; END`)
	request("POST", "/bulk", owner, bulk, 500, "332")
	counts(1)
	f.exec(`DROP TRIGGER fail_insert`)
	rows := request("POST", "/bulk", owner, bulk, 201, "039")["connections"].([]any)
	if len(rows) != 2 {
		t.Fatal("expected two created connections")
	}
	second := verify(rows[0].(object), "tuya_cloud", "Home", tuyaPublic, tuyaPrivate)
	third := verify(rows[1].(object), "ufanet-smart-home", "Door", `{"contract":"001"}`, ufanetPrivate)
	if second == id {
		t.Fatal("duplicate account reused an existing connection")
	}
	counts(3)
	batch := fmt.Sprintf("/bulk/%d,%d", second, third)
	request("DELETE", path, owner, "", 404, "217")
	request("DELETE", batch, owner, "", 404, "217")
	counts(3)

	// Read, rename and delete must work without the credential key.
	t.Setenv("ZEROHOME_CONNECTION_KEY_HEX", "")
	h = f.api(MediaConfig{AllowQuiescentConnectionDelete: true})
	for _, op := range []struct{ method, body string }{{"GET", ""}, {"PATCH", rename}, {"DELETE", ""}} {
		request(op.method, path, "", op.body, 401, "177")
		request(op.method, path, foreign, op.body, 404, "215")
	}
	if !reflect.DeepEqual(request("GET", path, owner, "", 200, "000")["connection"], created) || !reflect.DeepEqual(request("GET", batch, owner, "", 200, "000")["connections"], rows) {
		t.Fatal("readback differs from create response")
	}
	assertSessionItemJSON(t, request("GET", "", foreign, "", 200, "019")["connections"], `[]`)
	listed := request("GET", "?sort_by=id&order=ASC", owner, "", 200, "000")["connections"]
	if !reflect.DeepEqual(listed, []any{created, rows[0], rows[1]}) {
		t.Fatal("owner list differs from created connections")
	}
	updated := request("PATCH", path, owner, rename, 200, "002")["connection"].(object)
	if verify(updated, "tuya_cloud", "Office", tuyaPublic, tuyaPrivate) != id || !reflect.DeepEqual(request("GET", path, owner, "", 200, "000")["connection"], updated) {
		t.Fatal("rename did not persist")
	}

	f.exec(`UPDATE connections SET enabled=1 WHERE id=?`, id)
	request("DELETE", path, owner, "", 423, "307")
	f.exec(`UPDATE connections SET enabled=0 WHERE id=?`, id)
	f.exec(`INSERT INTO connection_resources (connection_id,external_id,resource_type,name,capabilities,attributes,available,first_seen_at,last_seen_at)
	 VALUES (?,'door','camera','Door','{}','{}',0,1,1)`, third)
	request("DELETE", batch, owner, "", 423, "307")
	counts(3)
	f.check(`SELECT COUNT(*)=1 FROM connection_resources WHERE connection_id=?`, third)
	f.exec(`DELETE FROM connection_resources WHERE connection_id=?`, third)
	f.exec(`INSERT INTO user_tile_layout VALUES (7,'home',CONCAT('connection:',?),1)`, id)
	request("DELETE", path, owner, "", 423, "307")
	f.exec(`DELETE FROM user_tile_layout WHERE tile_key=CONCAT('connection:',?)`, id)

	// A late parent failure must restore both credentials and the earlier deletion.
	f.exec(`CREATE TRIGGER fail_delete BEFORE DELETE ON connections FOR EACH ROW BEGIN
	 IF OLD.provider='ufanet-smart-home' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture-failure'; END IF; END`)
	request("DELETE", batch, owner, "", 500, "332")
	counts(3)
	verify(rows[0].(object), "tuya_cloud", "Home", tuyaPublic, tuyaPrivate)
	verify(rows[1].(object), "ufanet-smart-home", "Door", `{"contract":"001"}`, ufanetPrivate)
	f.exec(`DROP TRIGGER fail_delete`)
	deleted := request("DELETE", batch, owner, "", 200, "009")
	assertSessionItemJSON(t, deleted, fmt.Sprintf(`{"connections":[{"id":%d},{"id":%d}]}`, second, third))
	counts(1)
	verify(updated, "tuya_cloud", "Office", tuyaPublic, tuyaPrivate)
	deleted = request("DELETE", path, owner, "", 200, "009")
	assertSessionItemJSON(t, deleted, fmt.Sprintf(`{"connection":{"id":%d}}`, id))
	counts(0)
	request("GET", path, owner, "", 404, "215")
}
