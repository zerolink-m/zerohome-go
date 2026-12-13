package store

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

type connectionCreateScript struct {
	*script
	envelopes []string
}

func (s *connectionCreateScript) Connect(context.Context) (driver.Conn, error) { return s, nil }
func (s *connectionCreateScript) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if query == insertConnectionCredentials {
		s.envelopes = append(s.envelopes, args[1].Value.(string))
		args[1].Value = "<sealed>"
	}
	step := s.next("exec", query, args)
	return createdUserID(step.affected), step.err
}

func TestCreateDisabledConnection(t *testing.T) {
	key := bytes.Repeat([]byte{22}, 32)
	t.Setenv(connectionKeyEnv, hex.EncodeToString(key))
	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	box, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		t.Fatal(err)
	}
	const id int64 = 27
	now := time.Unix(700, 0)
	failure := errors.New("synthetic failure")
	for _, tc := range []struct {
		role, provider, public string
		meta                   map[string]any
	}{
		{"user", "tuya_cloud", `{"access_id":"aid","endpoint":"openapi.tuyaeu.com","tuya_uid":123}`, map[string]any{"access_id": "aid", "access_secret": "hidden-value", "endpoint": "openapi.tuyaeu.com", "tuya_uid": json.Number("123")}},
		{"admin", "ufanet-smart-home", `{"contract":"001"}`, map[string]any{"contract": "001", "password": "hidden-value"}},
	} {
		p := Principal{UserID: 8, Role: tc.role}
		input, err := NewDisabledConnection(tc.provider, "Home", tc.meta)
		if err != nil {
			t.Fatal(err)
		}
		original, _ := json.Marshal(tc.meta)
		tc.meta["extra"] = "must not be persisted"
		ins := step{kind: "exec", query: insertDisabledConnection, args: []any{p.UserID, tc.provider, "Home", tc.public, now.Unix(), now.Unix()}, affected: id}
		credentials := step{kind: "exec", query: insertConnectionCredentials, args: []any{id, "<sealed>", now.Unix()}, affected: 1}
		cols, args := connectionProjection(p)
		visible, more := connectionVisibility(p)
		read := step{kind: "query", query: cols + connectionFrom + visible + ` AND c.id IN (?)`, args: append(append(args, more...), id), data: [][]driver.Value{{id, p.UserID, tc.provider, "Home", int64(0), "unknown", nil, nil, now.Unix(), now.Unix(), []byte(tc.public), nil}}}
		badInsert, badCredentials, badRead := ins, credentials, read
		badInsert.err, badCredentials.err, badRead.err = failure, failure, failure
		t.Run(tc.provider+"/batch", func(t *testing.T) {
			const secondID int64 = 31
			secondInsert := ins
			secondInsert.affected = secondID
			secondCredentials := step{kind: "exec", query: insertConnectionCredentials, args: []any{secondID, "<sealed>", now.Unix()}, affected: 1}
			failedCredentials := secondCredentials
			failedCredentials.err = failure
			secondRow := append([]driver.Value{secondID}, read.data[0][1:]...)
			readBoth := step{kind: "query", query: cols + connectionFrom + visible + ` AND c.id IN (?, ?)`, args: append(append(args, more...), id, secondID), data: [][]driver.Value{secondRow, read.data[0]}}
			for _, batch := range []struct {
				steps []step
				want  error
			}{
				{[]step{{kind: "begin"}, ins, credentials, secondInsert, secondCredentials, readBoth, {kind: "commit"}}, nil},
				{[]step{{kind: "begin"}, ins, credentials, secondInsert, failedCredentials, {kind: "rollback"}}, failure},
			} {
				scriptDB := &connectionCreateScript{script: &script{t: t, steps: batch.steps}}
				db := sql.OpenDB(scriptDB)
				defer db.Close()
				rows, err := (Store{DB: db}).CreateDisabledConnections(context.Background(), p, []DisabledConnection{input, input}, now)
				if !errors.Is(err, batch.want) || len(scriptDB.steps) != 0 || err != nil && rows != nil {
					t.Fatal("wrong batch transaction outcome")
				}
				if err == nil && (len(rows) != 2 || rows[0].ID != id || rows[1].ID != secondID) {
					t.Fatal("incorrect batch projection order")
				}
				if len(scriptDB.envelopes) != 2 {
					t.Fatal("missing sealed credentials")
				}
				for i, rowID := range []int64{id, secondID} {
					var envelope map[string][]byte
					if json.Unmarshal([]byte(scriptDB.envelopes[i]), &envelope) != nil || len(envelope) != 1 || strings.Contains(scriptDB.envelopes[i], "hidden-value") {
						t.Fatal("invalid batch envelope")
					}
					plain, err := box.Open(nil, nil, envelope["aes256gcm_v1"], []byte(fmt.Sprintf("connection:v1:8:%d:%s", rowID, tc.provider)))
					if err != nil || !bytes.Equal(plain, original) {
						t.Fatal("batch credentials not bound to row")
					}
				}
			}
		})
		var previous string
		for _, test := range []struct {
			label string
			steps []step
			want  error
		}{
			{"success", []step{{kind: "begin"}, ins, credentials, read, {kind: "commit"}}, nil},
			{"insert", []step{{kind: "begin"}, badInsert, {kind: "rollback"}}, failure},
			{"credentials", []step{{kind: "begin"}, ins, badCredentials, {kind: "rollback"}}, failure},
			{"read", []step{{kind: "begin"}, ins, credentials, badRead, {kind: "rollback"}}, failure},
			{"commit", []step{{kind: "begin"}, ins, credentials, read, {kind: "commit", err: failure}}, failure},
		} {
			t.Run(tc.provider+"/"+test.label, func(t *testing.T) {
				s := &connectionCreateScript{script: &script{t: t, steps: test.steps}}
				db := sql.OpenDB(s)
				defer db.Close()
				row, err := (Store{DB: db}).CreateDisabledConnection(context.Background(), p, input, now)
				if !errors.Is(err, test.want) || len(s.steps) != 0 {
					t.Fatalf("unexpected result %v, remaining steps %d", err, len(s.steps))
				}
				if err != nil && row.ID != 0 {
					t.Fatal("returned uncommitted connection")
				}
				if err == nil && (row.ID != id || !input.Matches(p, row) || row.Meta["access_secret"] != nil || row.Meta["password"] != nil) {
					t.Fatal("incorrect create projection")
				}
				if test.label == "insert" {
					return
				}
				var envelope map[string][]byte
				sealed := s.envelopes[0]
				if sealed == previous || strings.Contains(sealed, "hidden-value") || json.Unmarshal([]byte(sealed), &envelope) != nil || len(envelope) != 1 {
					t.Fatal("invalid or reused envelope")
				}
				previous = sealed
				ciphertext := envelope["aes256gcm_v1"]
				aad := fmt.Sprintf("connection:v1:8:27:%s", tc.provider)
				plain, err := box.Open(nil, nil, ciphertext, []byte(aad))
				if err != nil || !bytes.Equal(plain, original) {
					t.Fatal("credential round trip failed")
				}
				if _, err := box.Open(nil, nil, ciphertext, []byte(strings.Replace(aad, ":27:", ":28:", 1))); err == nil {
					t.Fatal("credential transplant accepted")
				}
			})
		}
	}
}

func testCreateDisabledConnectionMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	mysqlExec(t, db, `CREATE TABLE connections (id INT PRIMARY KEY AUTO_INCREMENT, uid INT NOT NULL, provider VARCHAR(64) NOT NULL,
		name VARCHAR(255) NOT NULL, meta JSON NOT NULL, enabled SMALLINT NOT NULL, status VARCHAR(32) NOT NULL,
		last_checked_at BIGINT, last_synced_at BIGINT, last_sync_error TEXT, added_at BIGINT NOT NULL, updated_at BIGINT NOT NULL,
		sync_revision BIGINT NOT NULL)`)
	mysqlExec(t, db, `CREATE TABLE connection_credentials (connection_id INT PRIMARY KEY, credentials JSON NOT NULL, updated_at BIGINT NOT NULL,
		FOREIGN KEY (connection_id) REFERENCES connections(id) ON DELETE CASCADE)`)
	mysqlExec(t, db, `CREATE TABLE invitations (device_type VARCHAR(16), device_id INT, status VARCHAR(16), recipient_id INT)`)
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	t.Setenv(connectionKeyEnv, hex.EncodeToString(key))
	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	box, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		t.Fatal(err)
	}
	s := Store{DB: db}
	now := time.Unix(700, 0)
	for _, tc := range []struct {
		actor    Principal
		provider string
		meta     map[string]any
	}{
		{Principal{UserID: 8, Role: "user"}, "tuya_cloud", map[string]any{"access_id": "fixture", "endpoint": "eu", "access_secret": "fixture-secret", "tuya_uid": "test"}},
		{Principal{UserID: 9, Role: "admin"}, "ufanet-smart-home", map[string]any{"contract": "0001", "password": "fixture-secret"}},
	} {
		input, err := NewDisabledConnection(tc.provider, "Home", tc.meta)
		if err != nil {
			t.Fatal(err)
		}
		row, err := s.CreateDisabledConnection(ctx, tc.actor, input, now)
		if err != nil || !input.Matches(tc.actor, row) || row.Meta["access_secret"] != nil || row.Meta["password"] != nil {
			t.Fatalf("disabled %s projection: %v", tc.provider, err)
		}
		var raw []byte
		err = db.QueryRowContext(ctx, `SELECT cr.credentials FROM connections c JOIN connection_credentials cr ON cr.connection_id=c.id
			WHERE c.id=? AND c.uid=? AND c.enabled=0 AND c.status='unknown' AND c.sync_revision=0 AND cr.updated_at=700
			AND c.meta=CAST(? AS JSON)`, row.ID, tc.actor.UserID, string(input.public)).Scan(&raw)
		if err != nil {
			t.Fatal(err)
		}
		var envelope map[string][]byte
		if bytes.Contains(raw, []byte("fixture-secret")) || json.Unmarshal(raw, &envelope) != nil || len(envelope) != 1 {
			t.Fatal("expected only an encrypted credential envelope")
		}
		sealed := envelope["aes256gcm_v1"]
		aad := func(uid, id int64) []byte { return []byte(fmt.Sprintf("connection:v1:%d:%d:%s", uid, id, tc.provider)) }
		plain, err := box.Open(nil, nil, sealed, aad(tc.actor.UserID, row.ID))
		want, _ := json.Marshal(tc.meta)
		if err != nil || !bytes.Equal(plain, want) {
			t.Fatal("stored credentials failed round trip")
		}
		for _, other := range [][]byte{aad(tc.actor.UserID+1, row.ID), aad(tc.actor.UserID, row.ID+1)} {
			if _, err := box.Open(nil, nil, sealed, other); err == nil {
				t.Fatal("credential transplant accepted")
			}
		}
		if _, err := s.GetConnections(ctx, Principal{Role: "user", UserID: 10}, []int64{row.ID}); err != ErrConnectionNotFound {
			t.Fatalf("unrelated account access: %v", err)
		}
	}
	mysqlExec(t, db, `CREATE TRIGGER reject_credentials BEFORE INSERT ON connection_credentials FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='reject credentials'`)
	input, err := NewDisabledConnection("ufanet-smart-home", "rollback", map[string]any{"contract": "001", "password": "fixture-secret"})
	if err != nil {
		t.Fatal(err)
	}
	if row, err := s.CreateDisabledConnection(ctx, Principal{UserID: 8, Role: "user"}, input, now); err == nil || !strings.Contains(err.Error(), "reject credentials") || row.ID != 0 {
		t.Fatalf("credential failure should abort creation: %v", err)
	}
	mysqlWant(t, db, `SELECT COUNT(*) FROM connections`, "2")
	mysqlWant(t, db, `SELECT COUNT(*) FROM connection_credentials`, "2")
}

func TestCreateDisabledConnectionGuards(t *testing.T) {
	p := Principal{UserID: 1, Role: "user"}
	input, err := NewDisabledConnection("ufanet-smart-home", strings.Repeat("界", 255), map[string]any{"contract": "01", "password": "secret"})
	if err != nil {
		t.Fatal(err)
	}
	s := testStore(t)
	for _, key := range []string{"", "not-hex", strings.Repeat("aa", 31)} {
		t.Setenv(connectionKeyEnv, key)
		if _, err := s.CreateDisabledConnection(context.Background(), p, input, time.Now()); err != ErrConnectionKeyUnavailable {
			t.Fatalf("unexpected key guard %v", err)
		}
	}
	for _, other := range []Principal{{Role: "admin"}, {UserID: 1, Role: "guest"}} {
		if _, err := s.CreateDisabledConnection(context.Background(), other, input, time.Now()); err != ErrForbidden {
			t.Fatalf("unexpected principal guard %v", err)
		}
	}
	if _, err := s.CreateDisabledConnection(context.Background(), p, DisabledConnection{}, time.Now()); err != ErrInvalidConnection {
		t.Fatal("accepted empty input")
	}
	for _, meta := range []map[string]any{{"contract": "01", "password": " \t"}, {"contract": 1, "password": "s"}, {"contract": "01", "password": "s", "uid": 8}} {
		if _, err := NewDisabledConnection("ufanet-smart-home", "x", meta); err != ErrInvalidConnection {
			t.Fatal("accepted invalid metadata")
		}
	}
	for _, meta := range []map[string]any{{"access_id": "id", "access_secret": "", "endpoint": "eu"}, {"access_id": "id", "access_secret": "s", "endpoint": "cn", "tuya_uid": map[string]any{"password": "s"}}} {
		if _, err := NewDisabledConnection("tuya_cloud", "x", meta); err != ErrInvalidConnection {
			t.Fatal("accepted invalid metadata")
		}
	}
}
