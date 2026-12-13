package store

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"slices"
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
	_, err := s.DeleteUsers(ctx, p, []int64{id})
	return err
}

// DeleteUsers atomically deletes quiescent accounts, returning the offending
// ID on an item failure. Partial callers must submit one transaction per ID.
func (s Store) DeleteUsers(ctx context.Context, p Principal, ids []int64) (int64, error) {
	if p.UserID <= 0 || p.Role != "admin" {
		return 0, ErrForbidden
	}
	if p.SessionID <= 0 {
		return 0, ErrTokenInvalid
	}
	if len(ids) == 0 || len(ids) > MaxSessionBulk {
		return 0, errors.New("invalid number of user deletions")
	}
	if len(ids) == 1 && (ids[0] <= 0 || ids[0] > math.MaxInt32) {
		return ids[0], ErrUserNotFound
	}
	if s.DB == nil {
		return 0, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	// Lock all accounts (including the surviving actor) in primary-key order
	// before locking the credential. Validate and delete in request order.
	type account struct {
		role, email string
		push        bool
	}
	accounts := make(map[int64]account, len(ids)+1)
	lockIDs := append([]int64{p.UserID}, ids...)
	slices.Sort(lockIDs)
	for _, uid := range slices.Compact(lockIDs) {
		if uid != p.UserID && (uid <= 0 || uid > math.MaxInt32) {
			continue
		}
		var row account
		err := tx.QueryRowContext(ctx, lockUserForDelete, uid).Scan(&row.role, &row.email, &row.push)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return 0, err
		}
		accounts[uid] = row
	}
	if accounts[p.UserID].role != "admin" {
		return 0, ErrForbidden
	}
	var present int
	if err := tx.QueryRowContext(ctx, lockUserDeleteSession, p.SessionID, p.UserID).Scan(&present); errors.Is(err, sql.ErrNoRows) {
		return 0, ErrTokenInvalid
	} else if err != nil {
		return 0, err
	}
	for _, id := range ids {
		if id == p.UserID {
			return id, ErrUserDeleteSelf
		}
		target := accounts[id]
		if target.role == "" {
			return id, ErrUserNotFound
		}
		if target.push {
			return id, ErrUserDeleteLocked
		}
		if err := deleteLockedUser(ctx, tx, id, target.email); err != nil {
			return id, err
		}
	}
	return 0, tx.Commit()
}

func deleteLockedUser(ctx context.Context, tx *sql.Tx, id int64, email string) error {
	var present int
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
		{`SELECT 1 FROM invitations WHERE invited_by = ? OR recipient_id = ? OR LOWER(email) = LOWER(?) LIMIT 1 FOR UPDATE`, []any{id, id, email}},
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
	return nil
}
