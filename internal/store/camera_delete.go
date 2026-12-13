package store

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"strconv"
)

const (
	ErrImportedCameraDeleteViaConnection Error = "imported camera can only be deleted with its connection"
	ErrCameraDeleteLocked                Error = "camera has dependencies outside the database-only delete scope"
)

const lockCameraForDelete = `SELECT cam.owner, cam.connection_resource_id, cam.enabled, cam.notify, cam.record,
 cam.onvif_enabled, cam.onvif_snapshot_enabled, cam.onvif_ptz_enabled,
 (cam.record_type IS NOT NULL OR (cam.record_metadata IS NOT NULL AND JSON_TYPE(cam.record_metadata) <> 'NULL')),
 ((cam.protocol IS NOT NULL AND CAST(cam.protocol AS BINARY) <> 'rtsp') OR
  (cam.control_protocol IS NOT NULL AND CAST(cam.control_protocol AS BINARY) <> 'onvif'))` + cameraAvailable

const lockCameraDeleteSetting = "SELECT `key`, value FROM global_settings WHERE `key` = ? FOR UPDATE"

// DeleteCamera implements the pinned single-camera database cascade only for
// quiescent local cameras. Callers must not use it alongside live media workers:
// a database transaction cannot fence external processes or object writes.
func (s Store) DeleteCamera(ctx context.Context, p Principal, id int64) error {
	if p.UserID <= 0 || p.Role != "user" && p.Role != "admin" {
		return ErrForbidden
	}
	if id <= 0 || id > math.MaxInt32 {
		return ErrCameraNotFound
	}
	if s.DB == nil {
		return ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	query := lockCameraForDelete
	var args []any
	if p.Role != "admin" {
		query += cameraPatchGrant // Same direct-invite visibility as pinned PATCH; no connection grants.
		args = append(args, p.UserID, p.UserID)
	}
	var owner, enabled, notify, record, onvif, snapshot, ptz int64
	var resourceID sql.NullInt64
	var recordingConfigured, unsupportedProtocols bool
	err = tx.QueryRowContext(ctx, query+` AND cam.id = ? FOR UPDATE`, append(args, id)...).
		Scan(&owner, &resourceID, &enabled, &notify, &record, &onvif, &snapshot, &ptz, &recordingConfigured, &unsupportedProtocols)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrCameraNotFound
	}
	if err != nil {
		return err
	}
	if p.Role != "admin" && owner != p.UserID {
		return ErrCameraNotManageable
	}
	if resourceID.Valid {
		return ErrImportedCameraDeleteViaConnection
	}
	if enabled != 0 || notify != 0 || record != 0 || onvif != 0 || snapshot != 0 || ptz != 0 || recordingConfigured || unsupportedProtocols {
		return ErrCameraDeleteLocked
	}

	for _, key := range []string{"CLUSTER_ENABLED", "HLS_ENABLED", "INGEST_ENABLED", "WEBRTC_ENABLED"} {
		var storedKey string
		var raw string
		err := tx.QueryRowContext(ctx, lockCameraDeleteSetting, key).Scan(&storedKey, &raw)
		if errors.Is(err, sql.ErrNoRows) { // Pinned defaults are off.
			continue
		}
		if err != nil {
			return err
		}
		if storedKey != key || raw != "false" {
			return ErrCameraDeleteLocked
		}
	}

	// Use locking reads at repeatable read, not snapshot EXISTS reads, so
	// inserts into an empty matching range cannot slip in before the DELETE.
	// The pinned schema cascades motion_events via FK. Never let it discard
	// photo metadata (legacy filename or object key) without object cleanup.
	// The pinned application leaves push settings and notification jobs alone;
	// only allow those that do not require stopping work or handling photos.
	for _, check := range []string{
		`SELECT 1 FROM assignments WHERE resource_id = ? LIMIT 1 FOR UPDATE`,
		`SELECT 1 FROM motion_events WHERE cam_id = ? LIMIT 1 FOR UPDATE`,
		`SELECT 1 FROM push_settings WHERE device_type = 'cams' AND device_id = ? AND motion_detection_enabled <> 0 LIMIT 1 FOR UPDATE`,
		`SELECT 1 FROM notification_jobs WHERE device_type = 'cams' AND device_id = ?
 AND (CAST(state AS BINARY) NOT IN ('sent', 'failed') OR photo_key IS NOT NULL
      OR JSON_CONTAINS_PATH(payload, 'one', '$.photo_jpeg_b64')) LIMIT 1 FOR UPDATE`,
	} {
		var present int
		err := tx.QueryRowContext(ctx, check, id).Scan(&present)
		if err == nil {
			return ErrCameraDeleteLocked
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}

	for _, stmt := range []string{
		`DELETE FROM invitations WHERE device_type = 'cams' AND device_id = ?`,
		`DELETE FROM sharings WHERE device_type = 'cams' AND device_id = ?`,
		`DELETE FROM favorites WHERE device_type = 'cams' AND device_id = ?`,
	} {
		if _, err := tx.ExecContext(ctx, stmt, id); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM user_tile_layout WHERE area = 'cams' AND tile_key = ?`, "cam:"+strconv.FormatInt(id, 10)); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `DELETE FROM cams WHERE id = ? AND owner = ? AND connection_resource_id IS NULL`, id, owner)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return errors.New("camera delete did not affect exactly one row")
	}
	return tx.Commit()
}
