package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"testing"
)

func TestCameraSnapshotAccess(t *testing.T) {
	const selectMode = "SELECT COALESCE((SELECT COALESCE(value, 'null') FROM global_settings WHERE CAST(`key` AS BINARY) = 'CLUSTER_ENABLED'), 'false')"
	const eligible = ` AND cam.id = ? AND cam.enabled = 1 AND cam.connection_resource_id IS NULL AND cam.address IS NOT NULL AND CAST(cam.protocol AS BINARY) = 'rtsp'`
	const shared = " AND EXISTS (SELECT 1 FROM sharings AS sh WHERE sh.id = ? AND sh.device_id = cam.id AND CAST(sh.`type` AS BINARY) = 'stream' AND CAST(sh.device_type AS BINARY) = 'cams' AND sh.filename IS NULL)"
	member := Principal{UserID: 5, SessionID: 9, Role: "user"}
	admin := Principal{UserID: 5, SessionID: 9, Role: "admin"}
	for _, tc := range []struct {
		name  string
		p     Principal
		share int64
		grant string
		args  []any
		mode  string
		want  error
	}{
		{"member", member, 0, cameraGrant, []any{int64(5), int64(5), int64(5)}, "false", nil},
		{"hidden", member, 0, cameraGrant, []any{int64(5), int64(5), int64(5)}, "", ErrCameraNotFound},
		{"admin", admin, 0, "", nil, "false", nil},
		{"share", Principal{}, 7, shared, []any{int64(7)}, "false", nil},
		{"revoked share", Principal{}, 7, shared, []any{int64(7)}, "", ErrCameraNotFound},
		{"cluster", admin, 0, "", nil, "true", ErrCameraStreamClusterEnabled},
		{"bad setting", admin, 0, "", nil, "null", errInvalidGlobalSetting},
		{"bad trailing setting", admin, 0, "", nil, "false true", errInvalidGlobalSetting},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := step{kind: "query", query: selectMode + cameraAvailable + tc.grant + eligible, args: append(tc.args, int64(42))}
			if tc.mode != "" {
				st.data = [][]driver.Value{{[]byte(tc.mode)}}
			}
			err := testStore(t, st).CheckCameraSnapshot(t.Context(), tc.p, tc.share, 42)
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v want %v", err, tc.want)
			}
		})
	}
	for _, p := range []Principal{{}, {Role: "admin"}, {UserID: 5}, {SessionID: 9}} {
		if err := (Store{}).CheckCameraSnapshot(context.Background(), p, 0, 42); !errors.Is(err, ErrForbidden) {
			t.Fatalf("missing identity: %v", err)
		}
	}
	if err := (Store{}).CheckCameraSnapshot(t.Context(), admin, 7, 42); !errors.Is(err, ErrForbidden) {
		t.Fatalf("mixed identity: %v", err)
	}
}
