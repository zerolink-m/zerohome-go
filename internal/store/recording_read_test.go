package store

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"testing"
)

func TestCameraRecordingDirectory(t *testing.T) {
	const selectDirectory = `SELECT cam.connection_resource_id, cam.record, cam.record_type, cam.record_metadata` + cameraAvailable + ` AND cam.id = ?`
	const directGrant = ` AND (cam.owner = ? OR (cam.enabled = 1 AND EXISTS (
 SELECT 1 FROM invitations AS i JOIN users AS u ON u.id = ?
 WHERE i.status = 'accepted' AND i.device_type = 'cams' AND i.device_id = cam.id
 AND (i.recipient_id IS NULL OR i.recipient_id = u.id) AND CAST(LOWER(u.email) AS BINARY) = CAST(LOWER(i.email) AS BINARY)
)))`
	const id int64 = 7
	const path = "/operator-root/persisted/cam-7"
	valid := []driver.Value{nil, int64(1), "local", []byte(`{"local":{"path":"` + path + `"}}`)}
	member, admin := Principal{UserID: 2, Role: "user"}, Principal{UserID: 3, Role: "admin"}
	for _, tc := range []struct {
		name string
		p    Principal
		row  []driver.Value
		want string
		err  error
	}{
		{"owner or enabled direct invite", member, valid, path, nil},
		{"administrator", admin, valid, path, nil},
		{"missing or unauthorized", member, nil, "", ErrCameraNotFound},
		{"cloud eligibility checked before configuration", admin, []driver.Value{int64(1), nil, nil, nil}, "", ErrRecordingCloudCamera},
		{"recording disabled", member, []driver.Value{nil, int64(0), "local", valid[3]}, "", ErrRecordingNotConfigured},
		{"missing type", member, []driver.Value{nil, int64(1), nil, valid[3]}, "", ErrRecordingNotConfigured},
		{"missing local directory", admin, []driver.Value{nil, int64(1), "local", []byte(`{"local":{}}`)}, "", ErrRecordingNotConfigured},
		{"invalid metadata", admin, []driver.Value{nil, int64(1), "local", []byte(`{"local":{"path":123}}`)}, "", ErrRecordingNotConfigured},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := step{kind: "query", query: selectDirectory, args: []any{id}}
			if tc.p.Role != "admin" {
				st.query += directGrant
				st.args = append(st.args, tc.p.UserID, tc.p.UserID)
			}
			if tc.row != nil {
				st.data = [][]driver.Value{tc.row}
			}
			s := testStore(t, st)
			got, err := s.ReadCameraRecordingDirectory(context.Background(), tc.p, id)
			if !errors.Is(err, tc.err) || got.Path != tc.want {
				t.Fatalf("directory did not match; got %v, want %v", err, tc.err)
			}
			if data, err := json.Marshal(got); err != nil || string(data) != "{}" {
				t.Fatal("internal path serialized")
			}
		})
	}
	if _, err := (Store{}).ReadCameraRecordingDirectory(context.Background(), Principal{Role: "admin"}, id); !errors.Is(err, ErrForbidden) {
		t.Fatalf("unauthenticated admin: %v", err)
	}
}
