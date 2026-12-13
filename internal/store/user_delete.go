package store

import (
	"context"
	"database/sql"
	"errors"
	"math"
)

const (
	ErrUserDeleteLocked Error = "user has dependencies outside the database-only delete scope"
	ErrUserDeleteSelf   Error = "the acting administrator cannot delete their own account"
)

const lockUserForDelete = `SELECT role, email, push IS NOT NULL FROM users WHERE id = ? FOR UPDATE`
const lockUserDeleteSession = `SELECT 1 FROM sessions WHERE id = ? AND uid = ? AND token_hash IS NOT NULL FOR UPDATE`

// DeleteUser implements the pinned single-user cascade for a quiescent account
// only. It must not be used by a deployment running external lifecycle workers:
// MySQL locks can fence writes, but cannot undo in-flight delivery or streaming.
func (s Store) DeleteUser(ctx context.Context, p Principal, id int64) error {
	if p.UserID <= 0 || p.Role != "admin" {
		return ErrForbidden
	}
	if p.SessionID <= 0 {
		return ErrTokenInvalid
	}
	if id <= 0 || id > math.MaxInt32 {
		return ErrUserNotFound
	}
	if s.DB == nil {
		return ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Lock both user rows in primary-key order, then check the actor's current
	// role. Two admins concurrently targeting each other cannot both succeed:
	// the second transaction will find its actor gone. Self-delete is outside
	// this subset, so the locked actor is always a surviving administrator.
	type account struct {
		role, email string
		push        bool
	}
	var actor, target account
	lock := func(uid int64, dst *account) error {
		err := tx.QueryRowContext(ctx, lockUserForDelete, uid).Scan(&dst.role, &dst.email, &dst.push)
		if errors.Is(err, sql.ErrNoRows) {
			return nil // An empty role cannot be an authorized actor or valid target.
		}
		return err
	}
	if id < p.UserID {
		if err := lock(id, &target); err != nil {
			return err
		}
	}
	if err := lock(p.UserID, &actor); err != nil {
		return err
	}
	if id > p.UserID {
		if err := lock(id, &target); err != nil {
			return err
		}
	}
	if actor.role != "admin" {
		return ErrForbidden
	}
	var present int
	if err := tx.QueryRowContext(ctx, lockUserDeleteSession, p.SessionID, p.UserID).Scan(&present); errors.Is(err, sql.ErrNoRows) {
		return ErrTokenInvalid // Session revoked since request authentication.
	} else if err != nil {
		return err
	}
	if id == p.UserID {
		return ErrUserDeleteSelf
	}
	if target.role == "" {
		return ErrUserNotFound
	}
	if target.push {
		return ErrUserDeleteLocked
	}

	// The Python helper deletes owned cams, switches and connections and runs
	// camera cleanup after commit. Never let a user FK cascade bypass those
	// steps. Likewise, don't silently revoke grants or remove push settings
	// (the physical schema cascades them, even though the ORM omits that FK).
	// Push settings can affect motion and delivery for other users' devices.
	// Locking reads, including empty ranges, prevent concurrent inserts from
	// slipping through these checks before the user DELETE.
	for _, guard := range []struct {
		query string
		args  []any
	}{
		{`SELECT 1 FROM connections WHERE uid = ? LIMIT 1 FOR UPDATE`, []any{id}},
		{`SELECT 1 FROM cams WHERE owner = ? LIMIT 1 FOR UPDATE`, []any{id}},
		{`SELECT 1 FROM switches WHERE owner = ? LIMIT 1 FOR UPDATE`, []any{id}},
		{`SELECT 1 FROM invitations WHERE invited_by = ? OR recipient_id = ? OR LOWER(email) = LOWER(?) LIMIT 1 FOR UPDATE`, []any{id, id, target.email}},
		{`SELECT 1 FROM sharings WHERE uid = ? LIMIT 1 FOR UPDATE`, []any{id}},
		{`SELECT 1 FROM push_settings WHERE user_id = ? LIMIT 1 FOR UPDATE`, []any{id}},
		{`SELECT 1 FROM notification_jobs WHERE CAST(state AS BINARY) NOT IN ('sent', 'failed')
 AND JSON_CONTAINS(payload, JSON_ARRAY(CAST(? AS UNSIGNED)), '$.user_ids') LIMIT 1 FOR UPDATE`, []any{id}},
	} {
		err := tx.QueryRowContext(ctx, guard.query, guard.args...).Scan(&present)
		if err == nil {
			return ErrUserDeleteLocked
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}

	// Only private session and personalization rows are explicitly removed.
	// The pinned device activity FKs SET NULL on other users' devices;
	// timestamps and historical delivery records are left unchanged.
	for _, stmt := range []string{
		`DELETE FROM sessions WHERE uid = ?`,
		`DELETE FROM favorites WHERE user_id = ?`,
		`DELETE FROM user_tile_layout WHERE user_id = ?`,
	} {
		if _, err := tx.ExecContext(ctx, stmt, id); err != nil {
			return err
		}
	}
	res, err := tx.ExecContext(ctx, `DELETE FROM users WHERE id = ?`, id)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return errors.New("user delete did not affect exactly one row")
	}
	return tx.Commit()
}
