package store

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestConnectionCredentialRollback(t *testing.T) {
	original := strings.Repeat("ab", 32)
	t.Setenv(connectionKeyEnv, original)
	sealed := syncEnvelope(t, 8, 7, "tuya_cloud", tuyaMeta)
	var envelope map[string][]byte
	if err := json.Unmarshal([]byte(sealed), &envelope); err != nil {
		t.Fatal(err)
	}
	// Damage the authentication tag without breaking JSON or base64 framing.
	payload := envelope["aes256gcm_v1"]
	payload[len(payload)-1] ^= 1
	corrupt, err := json.Marshal(envelope)
	if err != nil {
		t.Fatal(err)
	}

	p := Principal{UserID: 8, Role: "user"}
	deny := syncTransport(func(*http.Request) (*http.Response, error) {
		t.Fatal("credential failure reached provider")
		return nil, nil
	})
	for _, tc := range []struct {
		name, key, record string
		want              error
	}{
		{"unavailable", "", sealed, ErrConnectionKeyUnavailable},
		{"invalid hex", original[:63] + "z", sealed, ErrConnectionKeyUnavailable},
		{"short", original[:62], sealed, ErrConnectionKeyUnavailable},
		{"long", original + "ab", sealed, ErrConnectionKeyUnavailable},
		{"replaced", strings.Repeat("cd", 32), sealed, ErrConnectionSync},
		{"corrupt tag", original, string(corrupt), ErrConnectionSync},
		{"plaintext credential row", original, tuyaMeta, ErrConnectionSync},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(connectionKeyEnv, tc.key)
			// Only the snapshot read and event lock/rollback are permitted. In
			// particular, no credential repair, revision or device write is scripted.
			read := step{kind: "query", query: readSyncConnection, args: []any{int64(7), p.UserID},
				data: [][]driver.Value{{int64(1), int64(3), tuyaPublic, tc.record}}}
			legacy := tuyaConnection(tuyaMeta) // matching plaintext must not rescue a bad record
			legacy.data[0][1] = tc.record
			locked := tuyaConnection(tuyaPublic)
			locked.data[0][1] = tc.record
			s := testStore(t, read, step{kind: "begin"}, locked, step{kind: "rollback"},
				step{kind: "begin"}, legacy, step{kind: "rollback"})
			if tc.want == ErrConnectionKeyUnavailable {
				input, err := NewDisabledConnection("ufanet-smart-home", "Home", map[string]any{"contract": "001", "password": "synthetic"})
				if err != nil {
					t.Fatal(err)
				}
				rows, err := s.CreateDisabledConnections(context.Background(), p, []DisabledConnection{input, input}, time.Unix(700, 0))
				if err != ErrConnectionKeyUnavailable || rows != nil {
					t.Fatal("batch did not fail before SQL")
				}
			}
			row, err := (ConnectionSync{s, deny}).SyncConnection(context.Background(), p, 7)
			if err != tc.want || row.ID != 0 {
				t.Fatal("sync did not reject credentials as expected")
			}
			if n, err := applyTuyaFixture(s, tuyaOn); n != 0 || err != ErrTuyaEventDB {
				t.Fatal("event did not fail closed")
			}

			if n, err := applyTuyaFixture(s, tuyaOn); n != 0 || err != ErrTuyaEventDB {
				t.Fatal("event accepted legacy plaintext alongside unusable credentials")
			}

			// Restore only the key. An intact record works again; a damaged
			// or plaintext one still cannot authorize device access.
			t.Setenv(connectionKeyEnv, original)
			steps := []step{{kind: "begin"}, locked}
			var want error = ErrTuyaEventDB
			if tc.record == sealed {
				device := tuyaDevice(0, 0, 100, 0)
				device.data = nil // authenticated, but no matching device
				steps = append(steps, device)
				want = nil
			}
			if n, err := applyTuyaFixture(testStore(t, append(steps, step{kind: "rollback"})...), tuyaOn); n != 0 || err != want {
				t.Fatal("unexpected result after restoring original key")
			}
		})
	}
}
