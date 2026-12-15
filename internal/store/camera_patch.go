package store

import (
	"context"
	"database/sql"
	"errors"
	"net/netip"
	"net/url"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	ErrCameraNotManageable       Error = "camera can be modified only by its owner or an admin"
	ErrImportedCameraReadOnly    Error = "imported camera is read-only"
	ErrCameraRecordingNotAllowed Error = "camera recording permission is required"
	ErrInvalidCameraPatch        Error = "invalid camera metadata patch"
)

// Source edits require an already disabled local RTSP camera.
type CameraPatch struct {
	Address, Path, Username, Password     *string `json:"-"`
	Port                                  *int64  `json:"-"`
	Name                                  *string
	Disable, DisableNotification          bool
	DisableRecording, DisableONVIF        bool
	DisableONVIFSnapshot, DisableONVIFPTZ bool
}

func (p CameraPatch) hasSource() bool {
	return p.Address != nil || p.Port != nil || p.Path != nil || p.Username != nil || p.Password != nil
}

// InvalidSourceFields returns field names only. Accept literal unicast IPs,
// never a URL, a resolver-dependent hostname or a scoped address.
func (p CameraPatch) InvalidSourceFields() []string {
	var bad []string
	text := func(v string, min, max int) bool {
		n := utf8.RuneCountInString(v)
		return n >= min && n <= max && utf8.ValidString(v) && !strings.ContainsFunc(v, unicode.IsControl)
	}
	if p.Address != nil {
		ip, err := netip.ParseAddr(*p.Address)
		if err != nil || ip.Zone() != "" || ip.Is4In6() || !ip.IsGlobalUnicast() || ip.Is4() && (ip.As4()[0] == 0 || ip.As4()[0] >= 240) {
			bad = append(bad, "address")
		}
	}
	if p.Port != nil && (*p.Port < 1 || *p.Port > 65535) {
		bad = append(bad, "port")
	}
	if p.Path != nil {
		v := *p.Path
		decoded, err := url.PathUnescape(v)
		if err != nil || !text(v, 0, 255) || !text(decoded, 0, 255) || strings.ContainsFunc(v, unicode.IsSpace) || strings.ContainsAny(decoded, "#\\") || strings.Contains(decoded, "://") || strings.HasPrefix(decoded, "//") || v != "" && !strings.HasPrefix(v, "/") {
			bad = append(bad, "path")
		}
	}
	if p.Username != nil && !text(*p.Username, 1, 255) {
		bad = append(bad, "username")
	}
	if p.Password != nil && !text(*p.Password, 1, 128) {
		bad = append(bad, "password")
	}
	return bad
}

// Unlike camera read routes, pinned PATCH grants visibility only to owners,
// admins and direct invitees. Invitees still cannot manage the camera.
const cameraPatchGrant = ` AND (cam.owner = ? OR (cam.enabled = 1 AND EXISTS (
 SELECT 1 FROM invitations AS i JOIN users AS u ON ` + directRecipientMatch + `
 WHERE i.status = 'accepted' AND i.device_type = 'cams' AND i.device_id = cam.id AND u.id = ?
)))`

// PatchCamera locks the camera through authorization, update and projection.
// This is a database-only operation: no notification, media, or worker hooks run.
func (s Store) PatchCamera(ctx context.Context, p Principal, id int64, patch CameraPatch, now time.Time) (CameraMetadata, bool, error) {
	results, err := s.PatchCameras(ctx, p, []CameraPatchItem{{ID: id, Patch: patch}}, false, now)
	if err != nil {
		return CameraMetadata{}, false, err
	}
	return results[0].Camera, results[0].Changed, nil
}

type CameraPatchItem struct {
	ID    int64
	Patch CameraPatch
}

type CameraPatchResult struct {
	ID      int64
	Camera  CameraMetadata
	Changed bool
	Err     error
}

// PatchCameras keeps all writes in one transaction. Only expected rejections
// before an UPDATE may be skipped; a SQL or projection failure aborts the batch.
func (s Store) PatchCameras(ctx context.Context, p Principal, items []CameraPatchItem, partial bool, now time.Time) ([]CameraPatchResult, error) {
	if p.UserID <= 0 || p.Role != "user" && p.Role != "admin" {
		return nil, ErrForbidden
	}
	if len(items) == 0 || len(items) > MaxCameraCreateBulk {
		return nil, ErrInvalidCameraPatch
	}
	seen := make(map[int64]bool, len(items))
	for _, item := range items {
		if seen[item.ID] {
			return nil, ErrInvalidCameraPatch
		}
		seen[item.ID] = true
		if !partial && len(items) == 1 && item.ID <= 0 {
			return nil, ErrCameraNotFound
		}
		if len(item.Patch.InvalidSourceFields()) != 0 {
			return nil, ErrInvalidCameraPatch
		}
		if name := item.Patch.Name; name != nil && (!utf8.ValidString(*name) || utf8.RuneCountInString(*name) > 255) {
			return nil, ErrInvalidCameraPatch
		}
	}
	if s.DB == nil {
		return nil, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	results := make([]CameraPatchResult, 0, len(items))
	for _, item := range items {
		row, changed, err := patchCameraTx(ctx, tx, p, item.ID, item.Patch, now)
		if err != nil {
			switch err {
			case ErrInvalidCameraPatch, ErrCameraNotFound, ErrCameraNotManageable, ErrImportedCameraReadOnly, ErrCameraRecordingNotAllowed:
				if !partial {
					return nil, err
				}
			default:
				return nil, err
			}
		}
		results = append(results, CameraPatchResult{ID: item.ID, Camera: row, Changed: changed, Err: err})
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return results, nil
}

func patchCameraTx(ctx context.Context, tx *sql.Tx, p Principal, id int64, patch CameraPatch, now time.Time) (CameraMetadata, bool, error) {
	var row CameraMetadata
	if id <= 0 {
		return row, false, ErrCameraNotFound
	}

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
	err := tx.QueryRowContext(ctx, query+` AND cam.id = ? FOR UPDATE`, append(args, id)...).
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
	var set []string
	var values []any
	var expected CameraStreamSource
	if patch.hasSource() {
		// A simultaneous disable never authorizes a source change.
		if enabled != 0 || record != 0 || onvif != 0 || snapshot != 0 || ptz != 0 {
			return row, false, ErrInvalidCameraPatch
		}
		var current CameraStreamSource
		var address sql.NullString
		err := tx.QueryRowContext(ctx, lockPatchSource, id, owner).Scan(&address, &current.Port, &current.Path, &current.Username, &current.Password)
		if errors.Is(err, sql.ErrNoRows) {
			return row, false, ErrInvalidCameraPatch
		}
		if err != nil {
			return row, false, err
		}
		current.Address = address.String
		expected = current
		change := func(column string, dest *string, v *string) {
			if v != nil && *dest != *v {
				*dest = *v
				set = append(set, column+" = ?")
				values = append(values, *v)
			}
		}
		change("address", &expected.Address, patch.Address)
		if patch.Port != nil && int64(current.Port) != *patch.Port {
			expected.Port = int(*patch.Port)
			set = append(set, "port = ?")
			values = append(values, *patch.Port)
		}
		change("path", &expected.Path, patch.Path)
		change("username", &expected.Username, patch.Username)
		change("password", &expected.Password, patch.Password)
		port := int64(expected.Port)
		merged := CameraPatch{Address: &expected.Address, Port: &port, Path: &expected.Path, Username: &expected.Username, Password: &expected.Password}
		if len(merged.InvalidSourceFields()) != 0 || !usableStandaloneSource(id, expected) {
			return row, false, ErrInvalidCameraPatch
		}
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

	if patch.hasSource() {
		// A disabled camera may still have an assignment. Lock the empty
		// range until commit, including against a concurrent handoff.
		var assigned int
		err := tx.QueryRowContext(ctx, lockPatchAssignment, id).Scan(&assigned)
		if err == nil {
			return row, false, ErrInvalidCameraPatch
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return row, false, err
		}
		// Recheck the authenticated principal after waiting for the camera lock.
		var role string
		var seen, clock int64
		err = tx.QueryRowContext(ctx, lockPatchSession, p.SessionID, p.UserID).Scan(&role, &seen)
		if errors.Is(err, sql.ErrNoRows) || err == nil && (p.SessionID <= 0 || role != p.Role) {
			return row, false, ErrTokenInvalid
		}
		if err != nil {
			return row, false, err
		}
		if err := tx.QueryRowContext(ctx, `SELECT UNIX_TIMESTAMP()`).Scan(&clock); err != nil {
			return row, false, err
		}
		if seen > clock || seen <= clock-int64(SessionIdleTimeout/time.Second) {
			return row, false, ErrTokenInvalid
		}
	}
	if patch.Name != nil && *patch.Name != name {
		set = append(set, "name = ?")
		values = append(values, *patch.Name)
	}
	touched := patch.Name != nil || patch.hasSource()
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
	localCamera := `id = ? AND owner = ? AND connection_resource_id IS NULL`
	if patch.hasSource() {
		localCamera += disabledRTSP
	}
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
	if owner <= 0 || patched.ID != id || patched.Owner != owner || patched.CameraOwnerMetadata == nil {
		return row, false, errors.New("invalid patched camera projection")
	}
	if patch.hasSource() && (patched.Address == nil || *patched.Address != expected.Address || patched.Port != int64(expected.Port) || patched.Path != expected.Path || patched.Username != expected.Username || patched.Password != expected.Password) {
		return row, false, errors.New("incorrect camera source projection")
	}
	return patched, changed, nil
}

const disabledRTSP = ` AND enabled = 0 AND record = 0 AND onvif_enabled = 0 AND onvif_snapshot_enabled = 0 AND onvif_ptz_enabled = 0 AND CAST(protocol AS BINARY) = 'rtsp'`
const lockPatchSource = `SELECT address, port, path, username, password FROM cams WHERE id = ? AND owner = ? AND connection_resource_id IS NULL` + disabledRTSP + ` FOR UPDATE`
const lockPatchAssignment = `SELECT 1 FROM assignments WHERE resource_id = ? LIMIT 1 FOR UPDATE`
const lockPatchSession = `SELECT u.role, s.last_seen FROM sessions AS s JOIN users AS u ON u.id = s.uid WHERE s.id = ? AND s.uid = ? FOR SHARE`
