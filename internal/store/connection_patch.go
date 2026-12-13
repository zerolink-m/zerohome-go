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

// PatchConnection locks the visible row through the permission check, optional
// rename and response read. An invitation confers visibility, not write access.
func (s Store) PatchConnection(ctx context.Context, p Principal, id int64, patch ConnectionPatch, now time.Time) (ConnectionMetadata, bool, error) {
	var row ConnectionMetadata
	if p.UserID <= 0 || p.Role != "user" && p.Role != "admin" {
		return row, false, ErrForbidden
	}
	if id <= 0 {
		return row, false, ErrConnectionNotFound
	}
	if patch.Name != nil && (*patch.Name == "" || !utf8.ValidString(*patch.Name) || utf8.RuneCountInString(*patch.Name) > MaxConnectionNameLength) {
		return row, false, ErrInvalidConnectionPatch
	}
	if s.DB == nil {
		return row, false, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return row, false, err
	}
	defer tx.Rollback()

	visible, args := connectionVisibility(p)
	var uid int64
	var name string
	err = tx.QueryRowContext(ctx, `SELECT c.uid, c.name`+connectionFrom+visible+` AND c.id = ? FOR UPDATE`, append(args, id)...).Scan(&uid, &name)
	if errors.Is(err, sql.ErrNoRows) {
		return row, false, ErrConnectionNotFound
	}
	if err != nil {
		return row, false, err
	}
	if p.Role != "admin" && uid != p.UserID {
		return row, false, ErrConnectionNotManageable
	}

	changed := patch.Name != nil && *patch.Name != name
	if changed {
		if _, err := tx.ExecContext(ctx, `UPDATE connections SET name = ?, updated_at = ? WHERE id = ?`, *patch.Name, now.Unix(), id); err != nil {
			return row, false, err
		}
	}

	projection, args := connectionProjection(p)
	rows, err := readConnections(ctx, tx, p, projection+connectionFrom+`c.id = ?`, append(args, id))
	if err != nil {
		return row, false, err
	}
	if len(rows) != 1 {
		return row, false, ErrConnectionNotFound
	}
	if err := tx.Commit(); err != nil {
		return row, false, err
	}
	return rows[0], changed, nil
}
