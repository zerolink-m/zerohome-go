package store

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"testing"
)

func TestCameraStreamSource(t *testing.T) {
	const selectSource = "SELECT cam.address, cam.port, cam.path, cam.username, cam.password"
	const localRTSP = "\n AND cam.id = ? AND cam.enabled = 1 AND cam.connection_resource_id IS NULL AND CAST(cam.protocol AS BINARY) = 'rtsp'"
	const clusterQuery = "SELECT `key`, value FROM global_settings WHERE CAST(`key` AS BINARY) = 'CLUSTER_ENABLED'"
	member, admin := Principal{UserID: 2, Role: "user"}, Principal{UserID: 3, Role: "admin"}
	const id int64 = 7
	args := []any{member.UserID, member.UserID, member.UserID, id}
	row := []driver.Value{"192.0.2.10", int64(554), "/live?token=private", "user", "secret"}
	want := CameraStreamSource{Address: row[0].(string), Port: 554, Path: row[2].(string), Username: "user", Password: "secret"}
	cluster := func(value string) step {
		st := step{kind: "query", query: clusterQuery}
		if value != "" {
			st.data = [][]driver.Value{{"CLUSTER_ENABLED", []byte(value)}}
		}
		return st
	}
	sourceStep := func(where string, args []any, row []driver.Value) step {
		st := step{kind: "query", query: selectSource + where + localRTSP, args: args}
		if row != nil {
			st.data = [][]driver.Value{row}
		}
		return st
	}
	for _, tc := range []struct {
		name   string
		p      Principal
		steps  []step
		source CameraStreamSource
		err    error
	}{
		{"non-admin uses camera visibility", member, []step{cluster(""), sourceStep(cameraAvailable+cameraGrant, args, row), {kind: "commit"}}, want, nil},
		{"admin requires local enabled RTSP too", admin, []step{cluster(`false`), sourceStep(cameraAvailable, []any{id}, row), {kind: "commit"}}, want, nil},
		{"no eligible row", member, []step{cluster(""), sourceStep(cameraAvailable+cameraGrant, args, nil), {kind: "rollback"}}, CameraStreamSource{}, ErrCameraNotFound},
		{"cluster enabled before source lookup", admin, []step{cluster(`true`), {kind: "rollback"}}, CameraStreamSource{}, ErrCameraStreamClusterEnabled},
		{"invalid cluster setting fails closed", member, []step{cluster(`{}`), {kind: "rollback"}}, CameraStreamSource{}, errInvalidGlobalSetting},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testStore(t, append([]step{{kind: "begin"}}, tc.steps...)...)
			got, err := s.ReadCameraStreamSource(context.Background(), tc.p, id)
			if !errors.Is(err, tc.err) || got != tc.source {
				t.Fatalf("source did not match expected value; got error %v, want %v", err, tc.err)
			}
			if data, err := json.Marshal(got); err != nil || string(data) != "{}" {
				t.Fatal("internal source fields serialized")
			}
		})
	}
	if _, err := (Store{}).ReadCameraStreamSource(context.Background(), Principal{Role: "admin"}, id); !errors.Is(err, ErrForbidden) {
		t.Fatalf("unauthenticated admin: %v", err)
	}
	if _, err := (Store{}).ReadCameraStreamSource(context.Background(), member, 0); !errors.Is(err, ErrCameraNotFound) {
		t.Fatalf("invalid camera ID: %v", err)
	}
}
