package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"time"
)

const ErrMotionEventDeleteLocked Error = "motion event is outside the quiescent metadata-only delete scope"

const lockMotionDeleteSession = `SELECT u.role FROM sessions AS s JOIN users AS u ON u.id = s.uid
 WHERE s.id = ? AND s.uid = ? AND CAST(s.token_hash AS BINARY) = CAST(? AS BINARY)
 AND CAST(s.ua AS BINARY) = CAST(? AS BINARY) AND s.last_seen > UNIX_TIMESTAMP() - ?
 AND s.last_seen <= UNIX_TIMESTAMP() FOR UPDATE`

// photo_filename is NOT NULL in the pinned schema. Only the exact empty
// basename, absent object/state and explicit empty recipient list qualify.
const motionMetadataOnly = `OCTET_LENGTH(photo_filename) = 0 AND photo_key IS NULL AND photo_state IS NULL
 AND CAST(notified_user_ids AS BINARY) = '[]'`

const lockMotionDeleteTarget = `SELECT e.cam_id, c.owner, (` + motionMetadataOnly + `),
 (c.enabled = 0 AND c.notify = 0 AND c.record = 0 AND c.connection_resource_id IS NULL)
 FROM motion_events AS e JOIN cams AS c ON c.id = e.cam_id JOIN users AS owner ON owner.id = c.owner
 WHERE e.id = ? FOR UPDATE`

// DeleteMotionEvent only removes one metadata row in an isolated deployment.
// SQL cannot fence external workers or establish that a storage object is gone.
func (s Store) DeleteMotionEvent(ctx context.Context, p Principal, id int64, token, ua string) error {
	if p.UserID <= 0 || p.SessionID <= 0 || (p.Role != "user" && p.Role != "admin") || !opaqueToken(token) {
		return ErrTokenInvalid
	}
	if id <= 0 {
		return ErrMotionEventNotFound
	}
	if s.DB == nil {
		return ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	digest := sha256.Sum256([]byte(token))
	var role string
	err = tx.QueryRowContext(ctx, lockMotionDeleteSession, p.SessionID, p.UserID, hex.EncodeToString(digest[:]), ua, int64(SessionIdleTimeout/time.Second)).Scan(&role)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrTokenInvalid
	}
	if err != nil {
		return err
	}
	if role != p.Role {
		return ErrTokenInvalid
	}
	var camera, owner int64
	var metadata, quiet sql.NullBool
	err = tx.QueryRowContext(ctx, lockMotionDeleteTarget, id).Scan(&camera, &owner, &metadata, &quiet)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrMotionEventNotFound
	}
	if err != nil {
		return err
	}
	if role != "admin" && owner != p.UserID {
		return ErrForbidden
	}
	if camera <= 0 || owner <= 0 || !metadata.Valid || !metadata.Bool || !quiet.Valid || !quiet.Bool {
		return ErrMotionEventDeleteLocked
	}
	if err := checkDeleteSettings(ctx, tx); err != nil {
		if errors.Is(err, ErrCameraDeleteLocked) {
			return ErrMotionEventDeleteLocked
		}
		return err
	}
	// Lock even empty ranges. Jobs have no event FK and may lack device
	// identifiers; require an empty queue, including terminal history.
	for _, guard := range []struct {
		query string
		args  []any
	}{
		{`SELECT 1 FROM assignments WHERE resource_id = ? LIMIT 1 FOR UPDATE`, []any{camera}},
		{`SELECT 1 FROM push_settings WHERE device_type = 'cams' AND device_id = ? AND NOT (motion_detection_enabled <=> 0) LIMIT 1 FOR UPDATE`, []any{camera}},
		{`SELECT 1 FROM motion_events WHERE cam_id = ? AND photo_state IS NOT NULL AND CAST(photo_state AS BINARY) NOT IN ('ready','failed') LIMIT 1 FOR UPDATE`, []any{camera}},
		{`SELECT 1 FROM notification_jobs LIMIT 1 FOR UPDATE`, nil},
	} {
		var found int
		err := tx.QueryRowContext(ctx, guard.query, guard.args...).Scan(&found)
		if err == nil {
			return ErrMotionEventDeleteLocked
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}
	res, err := tx.ExecContext(ctx, `DELETE FROM motion_events WHERE id = ? AND cam_id = ? AND `+motionMetadataOnly, id, camera)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrMotionEventDeleteLocked
	}
	return tx.Commit()
}
