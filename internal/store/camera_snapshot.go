package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

// CheckCameraSnapshot checks visibility, local eligibility and cluster mode in
// one statement without reading any source credentials. A positive shareID must
// already be authenticated against the signed stream scope by the caller.
func (s Store) CheckCameraSnapshot(ctx context.Context, p Principal, shareID, id int64) error {
	if id <= 0 {
		return ErrCameraNotFound
	}
	where, args := cameraVisibility(p)
	switch {
	case p.UserID > 0 && p.SessionID > 0 && shareID == 0:
	case p == (Principal{}) && shareID > 0:
		where = cameraAvailable + " AND EXISTS (SELECT 1 FROM sharings AS sh WHERE sh.id = ? AND sh.device_id = cam.id AND CAST(sh.`type` AS BINARY) = 'stream' AND CAST(sh.device_type AS BINARY) = 'cams' AND sh.filename IS NULL)"
		args = []any{shareID}
	default:
		return ErrForbidden
	}
	if s.DB == nil {
		return ErrNoDB
	}
	// Missing cluster setting defaults to false. An existing null or malformed
	// value must fail closed instead of being mistaken for an absent setting.
	const query = "SELECT COALESCE((SELECT COALESCE(value, 'null') FROM global_settings WHERE CAST(`key` AS BINARY) = 'CLUSTER_ENABLED'), 'false')"
	const local = ` AND cam.id = ? AND cam.enabled = 1 AND cam.connection_resource_id IS NULL AND cam.address IS NOT NULL AND CAST(cam.protocol AS BINARY) = 'rtsp'`
	var raw []byte
	err := s.DB.QueryRowContext(ctx, query+where+local, append(args, id)...).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrCameraNotFound
	}
	if err != nil {
		return err
	}
	enabled, ok := decodeNodeRuntimeValue(raw, settingBool)
	if !ok || !json.Valid(raw) {
		return errInvalidGlobalSetting
	}
	if enabled.(bool) {
		return ErrCameraStreamClusterEnabled
	}
	return nil
}
