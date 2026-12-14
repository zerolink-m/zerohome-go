package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"time"
)

const lockCameraMotionSession = `SELECT u.role, s.last_seen FROM sessions AS s JOIN users AS u ON u.id = s.uid
 WHERE s.id = ? AND s.uid = ? AND CAST(s.token_hash AS BINARY) = CAST(? AS BINARY)
 AND CAST(s.ua AS BINARY) = CAST(? AS BINARY) FOR SHARE`

// Match motion write eligibility except for the pause itself. Invitations and
// per-recipient preferences never confer control over a camera.
const cameraMotionTarget = `SELECT c.motion_paused FROM cams AS c JOIN users AS o ON o.id = c.owner
 WHERE c.id = ? AND c.owner > 0 AND (c.owner = ? OR ?)
 AND c.enabled = 1 AND c.connection_resource_id IS NULL AND o.motion_detection_allowed = 1
 AND c.motion_paused IN (0, 1)`

// ReadCameraMotionPaused returns persisted intent, not whether a detector is running.
func (s Store) ReadCameraMotionPaused(ctx context.Context, p Principal, id int64, token, ua string) (bool, error) {
	return s.cameraMotionPaused(ctx, p, id, token, ua, nil)
}

// SetCameraMotionPaused changes only the persisted flag. It neither starts nor
// stops a worker, and resuming does not imply that any detector is active.
func (s Store) SetCameraMotionPaused(ctx context.Context, p Principal, id int64, token, ua string, paused bool) error {
	_, err := s.cameraMotionPaused(ctx, p, id, token, ua, &paused)
	return err
}

func (s Store) cameraMotionPaused(ctx context.Context, p Principal, id int64, token, ua string, set *bool) (bool, error) {
	if p.UserID <= 0 || p.SessionID <= 0 || (p.Role != "user" && p.Role != "admin") || !opaqueToken(token) {
		return false, ErrTokenInvalid
	}
	if id <= 0 {
		return false, ErrCameraNotFound
	}
	if s.DB == nil {
		return false, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	digest := sha256.Sum256([]byte(token))
	var role string
	var seen int64
	err = tx.QueryRowContext(ctx, lockCameraMotionSession, p.SessionID, p.UserID, hex.EncodeToString(digest[:]), ua).Scan(&role, &seen)
	if errors.Is(err, sql.ErrNoRows) || err == nil && role != p.Role {
		return false, ErrTokenInvalid
	}
	if err != nil {
		return false, err
	}

	lock := " FOR SHARE"
	if set != nil {
		lock = " FOR UPDATE OF c FOR SHARE OF o"
	}
	var paused bool
	err = tx.QueryRowContext(ctx, cameraMotionTarget+lock, id, p.UserID, role == "admin").Scan(&paused)
	missing := errors.Is(err, sql.ErrNoRows)
	if err != nil && !missing {
		return false, err
	}
	// MySQL fixes UNIX_TIMESTAMP() at statement start. Check after both
	// locking reads so a session cannot expire while waiting on a row lock.
	var now int64
	if err := tx.QueryRowContext(ctx, `SELECT UNIX_TIMESTAMP()`).Scan(&now); err != nil {
		return false, err
	}
	if seen > now || seen <= now-int64(SessionIdleTimeout/time.Second) {
		return false, ErrTokenInvalid
	}
	if missing {
		return false, ErrCameraNotFound
	}
	if set != nil && paused != *set {
		result, err := tx.ExecContext(ctx, `UPDATE cams SET motion_paused = ? WHERE id = ?`, *set, id)
		if err != nil {
			return false, err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return false, err
		}
		if n != 1 {
			return false, ErrMotionCameraIneligible
		}
		paused = *set
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return paused, nil
}
