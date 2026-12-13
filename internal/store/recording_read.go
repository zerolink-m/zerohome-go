package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

const (
	ErrRecordingCloudCamera   Error = "local recordings unavailable for cloud camera"
	ErrRecordingNotConfigured Error = "camera recording not configured"
)

// CameraRecordingDirectory is internal configuration, never response data.
type CameraRecordingDirectory struct {
	Path string `json:"-"`
}

// ReadCameraRecordingDirectory authorizes against the camera and returns only
// its persisted local directory. These routes accept direct camera invitations,
// not connection grants or public recording share tokens.
func (s Store) ReadCameraRecordingDirectory(ctx context.Context, p Principal, id int64) (CameraRecordingDirectory, error) {
	if p.UserID <= 0 {
		return CameraRecordingDirectory{}, ErrForbidden
	}
	query := selectCameraRecordingDirectory
	args := []any{id}
	if p.Role != "admin" {
		query += ` AND (cam.owner = ? OR (cam.enabled = 1 AND EXISTS (
 SELECT 1 FROM invitations AS inv JOIN users AS recipient ON recipient.id = ?
 WHERE inv.status = 'accepted' AND inv.device_type = 'cams' AND inv.device_id = cam.id
 AND CAST(LOWER(recipient.email) AS BINARY) = CAST(LOWER(inv.email) AS BINARY)
)))`
		args = append(args, p.UserID, p.UserID)
	}
	return s.readRecordingDirectory(ctx, query, args...)
}

const selectCameraRecordingDirectory = `SELECT cam.connection_resource_id, cam.record, cam.record_type, cam.record_metadata` + cameraAvailable + ` AND cam.id = ?`

func (s Store) readRecordingDirectory(ctx context.Context, query string, args ...any) (CameraRecordingDirectory, error) {
	if s.DB == nil {
		return CameraRecordingDirectory{}, ErrNoDB
	}
	var resource, enabled sql.NullInt64
	var kind sql.NullString
	var raw []byte
	err := s.DB.QueryRowContext(ctx, query, args...).Scan(&resource, &enabled, &kind, &raw)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return CameraRecordingDirectory{}, ErrCameraNotFound
	case err != nil:
		return CameraRecordingDirectory{}, err
	case resource.Valid:
		return CameraRecordingDirectory{}, ErrRecordingCloudCamera
	case enabled.Int64 != 1 || kind.String != "local":
		return CameraRecordingDirectory{}, ErrRecordingNotConfigured
	}
	return localRecordingDirectory(raw)
}

func localRecordingDirectory(raw []byte) (CameraRecordingDirectory, error) {
	var meta struct {
		Local struct {
			Path string `json:"path"`
		} `json:"local"`
	}
	if json.Unmarshal(raw, &meta) != nil || meta.Local.Path == "" {
		return CameraRecordingDirectory{}, ErrRecordingNotConfigured
	}
	return CameraRecordingDirectory{Path: meta.Local.Path}, nil
}
