package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

const MaxSessionBulk = 100

const ErrInvalidSessionIDs Error = "invalid number of session IDs"

// prepareSessionItems applies scope before touching the database. Expiration
// cleanup is separate from the requested operation: it must persist even when
// there is no match or an atomic bulk deletion is rolled back.
func (s Store) prepareSessionItems(ctx context.Context, p Principal, uid, cutoff int64) error {
	if p.UserID <= 0 || (p.UserID != uid && p.Role != "admin") {
		return ErrForbidden
	}
	if s.DB == nil {
		return ErrNoDB
	}
	if _, err := s.DB.ExecContext(ctx, `DELETE FROM sessions WHERE uid = ? AND last_seen <= ?`, uid, cutoff); err != nil {
		return fmt.Errorf("remove expired sessions: %w", err)
	}
	var one int
	if err := s.DB.QueryRowContext(ctx, `SELECT 1 FROM users WHERE id = ?`, uid).Scan(&one); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrUserNotFound
		}
		return fmt.Errorf("check session owner: %w", err)
	}
	return nil
}

func uniqueSessionIDs(ids []int64) ([]int64, error) {
	out := make([]int64, 0, min(len(ids), MaxSessionBulk))
	seen := make(map[int64]struct{}, cap(out))
	for _, id := range ids {
		if _, ok := seen[id]; !ok {
			if len(out) == MaxSessionBulk {
				return nil, ErrInvalidSessionIDs
			}
			seen[id] = struct{}{}
			out = append(out, id)
		}
	}
	if len(out) == 0 {
		return nil, ErrInvalidSessionIDs
	}
	return out, nil
}

// GetSessionItems returns the live matches ordered by the first occurrence of
// each ID, omitting missing sessions. Pass only an authenticated Principal.
func (s Store) GetSessionItems(ctx context.Context, p Principal, uid int64, ids []int64, now time.Time) ([]Session, error) {
	ids, err := uniqueSessionIDs(ids)
	if err != nil {
		return nil, err
	}
	cutoff := idleCutoff(now)
	if err := s.prepareSessionItems(ctx, p, uid, cutoff); err != nil {
		return nil, err
	}
	args := make([]any, 0, 2+len(ids))
	args = append(args, uid, cutoff)
	for _, id := range ids {
		args = append(args, id)
	}
	stmt := `SELECT ` + sessionColumns + ` FROM sessions` + sessionScope + ` AND id IN (` + strings.Repeat("?, ", len(ids)-1) + `?)`
	rows, err := s.DB.QueryContext(ctx, stmt, args...)
	if err != nil {
		return nil, fmt.Errorf("query session items: %w", err)
	}
	defer rows.Close()
	byID := make(map[int64]Session, len(ids))
	for rows.Next() {
		var row Session
		if err := rows.Scan(&row.ID, &row.UID, &row.UA, &row.IP, &row.LastLogin, &row.LastSeen, &row.AddedAt, &row.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan session item: %w", err)
		}
		byID[row.ID] = row
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read session items: %w", err)
	}
	out := make([]Session, 0, len(byID))
	for _, id := range ids {
		if row, ok := byID[id]; ok {
			out = append(out, row)
		}
	}
	return out, nil
}

// DeleteSessionItems revokes live sessions, returning deleted and missing IDs
// in request order. In atomic mode, the first absent ID is returned as missing
// and none of the requested revocations persist. Pass an authenticated Principal.
func (s Store) DeleteSessionItems(ctx context.Context, p Principal, uid int64, ids []int64, partial bool, now time.Time) (deleted, missing []int64, err error) {
	ids, err = uniqueSessionIDs(ids)
	if err != nil {
		return nil, nil, err
	}
	cutoff := idleCutoff(now)
	if err := s.prepareSessionItems(ctx, p, uid, cutoff); err != nil {
		return nil, nil, err
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, nil, fmt.Errorf("begin session revoke: %w", err)
	}
	defer tx.Rollback()
	for _, id := range ids {
		// Check existence and ownership in the mutation itself so a concurrent
		// revoke cannot turn an already missing session into a reported success.
		result, err := tx.ExecContext(ctx, `DELETE FROM sessions`+sessionScope+` AND id = ?`, uid, cutoff, id)
		if err != nil {
			return nil, nil, fmt.Errorf("revoke session: %w", err)
		}
		count, err := result.RowsAffected()
		if err != nil {
			return nil, nil, fmt.Errorf("count revoked sessions: %w", err)
		}
		if count == 0 {
			if !partial {
				return nil, []int64{id}, nil
			}
			missing = append(missing, id)
		} else {
			deleted = append(deleted, id)
		}
	}
	if len(deleted) > 0 {
		if err := tx.Commit(); err != nil {
			return nil, nil, fmt.Errorf("commit session revoke: %w", err)
		}
	}
	return deleted, missing, nil
}
