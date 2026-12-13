package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	ErrCameraNotManageable       Error = "camera can be modified only by its owner or an admin"
	ErrImportedCameraReadOnly    Error = "imported camera is read-only"
	ErrCameraRecordingNotAllowed Error = "camera recording permission is required"
	ErrInvalidCameraPatch        Error = "invalid camera metadata patch"
)

// CameraPatch can rename a local camera and explicitly turn flags off. It
// cannot express activation, endpoint or credential changes, or device commands.
type CameraPatch struct {
	Name                                  *string
	Disable, DisableNotification          bool
	DisableRecording, DisableONVIF        bool
	DisableONVIFSnapshot, DisableONVIFPTZ bool
}

// Unlike camera read routes, pinned PATCH grants visibility only to owners,
// admins and direct invitees. Invitees still cannot manage the camera.
const cameraPatchGrant = ` AND (cam.owner = ? OR (cam.enabled = 1 AND EXISTS (
 SELECT 1 FROM invitations AS inv JOIN users AS recipient ON CAST(LOWER(recipient.email) AS BINARY) = CAST(LOWER(inv.email) AS BINARY)
 WHERE inv.status = 'accepted' AND inv.device_type = 'cams' AND inv.device_id = cam.id AND recipient.id = ?
)))`

// PatchCamera locks the camera through authorization, update and projection.
// This is a database-only operation: no notification, media, or worker hooks run.
func (s Store) PatchCamera(ctx context.Context, p Principal, id int64, patch CameraPatch, now time.Time) (CameraMetadata, bool, error) {
	var row CameraMetadata
	if p.UserID <= 0 || p.Role != "user" && p.Role != "admin" {
		return row, false, ErrForbidden
	}
	if id <= 0 {
		return row, false, ErrCameraNotFound
	}
	if patch.Name != nil && (!utf8.ValidString(*patch.Name) || utf8.RuneCountInString(*patch.Name) > 255) {
		return row, false, ErrInvalidCameraPatch
	}
	if s.DB == nil {
		return row, false, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return row, false, err
	}
	defer tx.Rollback()

	query := `SELECT cam.owner, cam.connection_resource_id, cam.name, cam.enabled, cam.notify, cam.record,
 cam.onvif_enabled, cam.onvif_snapshot_enabled, cam.onvif_ptz_enabled, cam.updated_at` + cameraAvailable
	args := []any{}
	if p.Role != "admin" {
		query += cameraPatchGrant
		args = append(args, p.UserID, p.UserID)
	}
	var owner, enabled, notify, record, onvif, snapshot, ptz, updatedAt int64
	var resourceID sql.NullInt64
	var name string
	err = tx.QueryRowContext(ctx, query+` AND cam.id = ? FOR UPDATE`, append(args, id)...).
		Scan(&owner, &resourceID, &name, &enabled, &notify, &record, &onvif, &snapshot, &ptz, &updatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return row, false, ErrCameraNotFound
	}
	if err != nil {
		return row, false, err
	}
	if p.Role != "admin" && owner != p.UserID {
		return row, false, ErrCameraNotManageable
	}
	if resourceID.Valid {
		return row, false, ErrImportedCameraReadOnly
	}
	if patch.DisableRecording {
		var allow sql.NullInt64
		err := tx.QueryRowContext(ctx, `SELECT allowrecord FROM users WHERE id = ? FOR UPDATE`, p.UserID).Scan(&allow)
		if errors.Is(err, sql.ErrNoRows) || err == nil && (!allow.Valid || allow.Int64 != 1) {
			return row, false, ErrCameraRecordingNotAllowed
		}
		if err != nil {
			return row, false, err
		}
	}

	var set []string
	var values []any
	if patch.Name != nil && *patch.Name != name {
		set = append(set, "name = ?")
		values = append(values, *patch.Name)
	}
	touched := patch.Name != nil
	for _, flag := range []struct {
		off        bool
		current    int64
		assignment string
	}{
		{patch.Disable, enabled, "enabled = 0"},
		{patch.DisableNotification, notify, "notify = 0"},
		{patch.DisableRecording, record, "record = 0"},
		{patch.DisableONVIF, onvif, "onvif_enabled = 0"},
		{patch.DisableONVIFSnapshot, snapshot, "onvif_snapshot_enabled = 0"},
		{patch.DisableONVIFPTZ, ptz, "onvif_ptz_enabled = 0"},
	} {
		if flag.off {
			touched = true
			if flag.current != 0 {
				set = append(set, flag.assignment)
			}
		}
	}
	changed := len(set) != 0
	// The pinned API refreshes updated_at for every non-empty patch, but the
	// success code depends only on whether the requested fields changed.
	if touched && now.Unix() != updatedAt {
		set = append(set, "updated_at = ?")
		values = append(values, now.Unix())
	}
	const localCamera = `id = ? AND owner = ? AND connection_resource_id IS NULL`
	if len(set) != 0 {
		res, err := tx.ExecContext(ctx, `UPDATE cams SET `+strings.Join(set, ", ")+` WHERE `+localCamera, append(values, id, owner)...)
		if err != nil {
			return row, false, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return row, false, err
		}
		if n != 1 {
			return row, false, errors.New("camera patch did not affect exactly one row")
		}
	}

	cols, args := cameraProjection(p)
	patched, err := scanCamera(tx.QueryRowContext(ctx, `SELECT `+cols+` FROM cams AS cam WHERE `+localCamera, append(args, id, owner)...), p)
	if err != nil {
		return row, false, err
	}
	if patched.ID != id || patched.Owner != owner || patched.CameraOwnerMetadata == nil {
		return row, false, errors.New("invalid patched camera projection")
	}
	if err := tx.Commit(); err != nil {
		return row, false, err
	}
	return patched, changed, nil
}
