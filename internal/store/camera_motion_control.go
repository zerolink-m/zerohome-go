package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"time"

	"github.com/go-sql-driver/mysql"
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

// CameraMotionStatus separates intent from the current lease's reported flag.
// A nil Active is unknown. The flag is not a worker health check.
type CameraMotionStatus struct {
	Paused bool
	Active *bool
}

func (s Store) ReadCameraMotionStatus(ctx context.Context, p Principal, id int64, token, ua string) (CameraMotionStatus, error) {
	return s.cameraMotionStatus(ctx, p, id, token, ua, nil)
}

// ReadCameraMotionPaused returns persisted intent, not whether a detector is running.
func (s Store) ReadCameraMotionPaused(ctx context.Context, p Principal, id int64, token, ua string) (bool, error) {
	status, err := s.ReadCameraMotionStatus(ctx, p, id, token, ua)
	return status.Paused, err
}

// SetCameraMotionPaused changes only the persisted flag. It neither starts nor
// stops a worker, and resuming does not imply that any detector is active.
func (s Store) SetCameraMotionPaused(ctx context.Context, p Principal, id int64, token, ua string, paused bool) error {
	_, err := s.cameraMotionStatus(ctx, p, id, token, ua, &paused)
	return err
}

func (s Store) cameraMotionStatus(ctx context.Context, p Principal, id int64, token, ua string, set *bool) (CameraMotionStatus, error) {
	if p.UserID <= 0 || p.SessionID <= 0 || (p.Role != "user" && p.Role != "admin") || !opaqueToken(token) {
		return CameraMotionStatus{}, ErrTokenInvalid
	}
	if id <= 0 {
		return CameraMotionStatus{}, ErrCameraNotFound
	}
	if s.DB == nil {
		return CameraMotionStatus{}, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return CameraMotionStatus{}, err
	}
	defer tx.Rollback()

	digest := sha256.Sum256([]byte(token))
	var role string
	var seen int64
	err = tx.QueryRowContext(ctx, lockCameraMotionSession, p.SessionID, p.UserID, hex.EncodeToString(digest[:]), ua).Scan(&role, &seen)
	if errors.Is(err, sql.ErrNoRows) || err == nil && role != p.Role {
		return CameraMotionStatus{}, ErrTokenInvalid
	}
	if err != nil {
		return CameraMotionStatus{}, err
	}

	lock := " FOR SHARE"
	if set != nil {
		lock = " FOR UPDATE OF c FOR SHARE OF o"
	}
	var paused bool
	err = tx.QueryRowContext(ctx, cameraMotionTarget+lock, id, p.UserID, role == "admin").Scan(&paused)
	missing := errors.Is(err, sql.ErrNoRows)
	if err != nil && !missing {
		return CameraMotionStatus{}, err
	}
	// MySQL fixes UNIX_TIMESTAMP() at statement start. Check after both
	// locking reads so a session cannot expire while waiting on a row lock.
	var now int64
	if err := tx.QueryRowContext(ctx, `SELECT UNIX_TIMESTAMP()`).Scan(&now); err != nil {
		return CameraMotionStatus{}, err
	}
	if seen > now || seen <= now-int64(SessionIdleTimeout/time.Second) {
		return CameraMotionStatus{}, ErrTokenInvalid
	}
	if missing {
		return CameraMotionStatus{}, ErrCameraNotFound
	}
	if set != nil && paused != *set {
		result, err := tx.ExecContext(ctx, `UPDATE cams SET motion_paused = ? WHERE id = ?`, *set, id)
		if err != nil {
			return CameraMotionStatus{}, err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return CameraMotionStatus{}, err
		}
		if n != 1 {
			return CameraMotionStatus{}, ErrMotionCameraIneligible
		}
		paused = *set
	}
	status := CameraMotionStatus{Paused: paused}
	if set == nil {
		status.Active, err = cameraMotionActivity(ctx, tx, id)
		if err != nil {
			return CameraMotionStatus{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return CameraMotionStatus{}, err
	}
	return status, nil
}

// Use a consistent read, not a lease lock. Only project a flag for one exact,
// current motion lease; MySQL's default collation is case insensitive.
func cameraMotionActivity(ctx context.Context, tx *sql.Tx, id int64) (*bool, error) {
	const query = `SELECT CASE WHEN COUNT(*) = 1 THEN MAX(CASE WHEN
   CAST(` + "`function`" + ` AS BINARY) = 'motion' AND generation > 0
   AND TRIM(owner_node_id) <> '' AND TRIM(holder) <> ''
   AND updated_at BETWEEN 1 AND UNIX_TIMESTAMP() AND expires_at > UNIX_TIMESTAMP()
   AND motion_active IN (0,1) THEN motion_active END) END
   FROM assignments WHERE ` + "`function`" + ` = 'motion' AND resource_id = ?`
	var active sql.NullBool
	err := tx.QueryRowContext(ctx, query, id).Scan(&active)
	if err != nil {
		// Older schemas and camera-only grants may lack the optional signal.
		var dbErr *mysql.MySQLError
		if errors.As(err, &dbErr) {
			switch dbErr.Number {
			case 1054, 1146, 1142, 1143:
				return nil, nil
			}
		}
		return nil, err
	}
	if !active.Valid {
		return nil, nil
	}
	return &active.Bool, nil
}
