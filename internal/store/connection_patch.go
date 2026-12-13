package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
	"unicode/utf8"
)

const (
	ErrConnectionNotManageable Error = "connection can be modified only by its owner or an admin"
	ErrInvalidConnectionPatch  Error = "invalid connection metadata patch"
	MaxConnectionNameLength          = 255
)

// ConnectionPatch can only change a connection's display name. It cannot
// express changes to provider configuration, access, or synchronization.
type ConnectionPatch struct {
	Name *string
}

type ConnectionEdit struct {
	ID    int64
	Patch ConnectionPatch
}

type ConnectionPatchResult struct {
	Connection ConnectionMetadata
	Changed    bool
	Err        error
}

func (s Store) PatchConnection(ctx context.Context, p Principal, id int64, patch ConnectionPatch, now time.Time) (ConnectionMetadata, bool, error) {
	rows, err := s.PatchConnections(ctx, p, []ConnectionEdit{{ID: id, Patch: patch}}, false, now)
	if err != nil {
		return ConnectionMetadata{}, false, err
	}
	return rows[0].Connection, rows[0].Changed, nil
}

// PatchConnections holds each visible row lock through commit. Only failures
// before mutation (missing or invited-only rows) can be skipped in partial mode.
func (s Store) PatchConnections(ctx context.Context, p Principal, edits []ConnectionEdit, partial bool, now time.Time) ([]ConnectionPatchResult, error) {
	if p.UserID <= 0 || p.Role != "user" && p.Role != "admin" {
		return nil, ErrForbidden
	}
	if len(edits) == 0 || len(edits) > MaxConnectionBulk {
		return nil, ErrInvalidConnectionPatch
	}
	if edits[0].ID <= 0 && !partial {
		return nil, ErrConnectionNotFound
	}
	seen := make(map[int64]bool, len(edits))
	for _, edit := range edits {
		name := edit.Patch.Name
		if seen[edit.ID] || name != nil && (*name == "" || !utf8.ValidString(*name) || utf8.RuneCountInString(*name) > MaxConnectionNameLength) {
			return nil, ErrInvalidConnectionPatch
		}
		seen[edit.ID] = true
	}
	if s.DB == nil {
		return nil, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	results := make([]ConnectionPatchResult, len(edits))
	visible, args := connectionVisibility(p)
	succeeded := make([]int64, 0, len(edits))
	for i, edit := range edits {
		if edit.ID <= 0 {
			if !partial {
				return nil, ErrConnectionNotFound
			}
			results[i].Err = ErrConnectionNotFound
			continue
		}
		var uid int64
		var name string
		err := tx.QueryRowContext(ctx, `SELECT c.uid, c.name`+connectionFrom+visible+` AND c.id = ? FOR UPDATE`, append(args, edit.ID)...).Scan(&uid, &name)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			err = ErrConnectionNotFound
		case err != nil:
			return nil, err
		case p.Role != "admin" && uid != p.UserID:
			err = ErrConnectionNotManageable
		}
		if err != nil {
			if !partial {
				return nil, err
			}
			results[i].Err = err
			continue
		}
		if next := edit.Patch.Name; next != nil && *next != name {
			if _, err := tx.ExecContext(ctx, `UPDATE connections SET name = ?, updated_at = ? WHERE id = ?`, *next, now.Unix(), edit.ID); err != nil {
				return nil, err
			}
			results[i].Changed = true
		}
		succeeded = append(succeeded, edit.ID)
	}
	if len(succeeded) == 0 {
		return results, nil
	}
	// Establish the repeatable-read snapshot only after locking all successes.
	rows, err := getConnections(ctx, tx, p, succeeded)
	if err != nil {
		return nil, err
	}
	for i := range results {
		if results[i].Err != nil {
			continue
		}
		row := rows[0]
		rows = rows[1:]
		if row.UID <= 0 || p.Role != "admin" && row.UID != p.UserID {
			return nil, errors.New("invalid connection patch projection")
		}
		results[i].Connection = row
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return results, nil
}
