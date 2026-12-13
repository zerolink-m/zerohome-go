package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	ErrSwitchNotManageable Error = "switch can be modified only by its owner or an admin"
	ErrSwitchSynced        Error = "synchronized switch is read-only"
	ErrInvalidSwitchPatch  Error = "invalid switch metadata patch"
)

// The pinned switch mutations recognize direct invitations for visibility,
// but not connection invitations. Visibility does not authorize mutations.
const switchWriteGrant = ` AND (sw.owner = ? OR (sw.enabled = 1 AND EXISTS (
			SELECT 1 FROM invitations AS i JOIN users AS u ON CAST(LOWER(u.email) AS BINARY) = CAST(LOWER(i.email) AS BINARY)
			WHERE i.device_type = 'switches' AND i.device_id = sw.id AND i.status = 'accepted' AND u.id = ?
		)))`

// SwitchPatch can rename a manual switch and turn off flags. The type cannot
// express activation, provider/endpoint changes, or any device command.
type SwitchPatch struct {
	Name                *string
	Disable             bool
	DisableNotification bool
}

// PatchSwitch locks the visible row through authorization, update, and response
// projection. It only changes local metadata; it never queues or initiates
// device operations. Read visibility (including a grant) is not write access.
func (s Store) PatchSwitch(ctx context.Context, p Principal, id int64, patch SwitchPatch, now time.Time) (SwitchMetadata, bool, error) {
	var row SwitchMetadata
	if p.UserID <= 0 || p.Role != "user" && p.Role != "admin" {
		return row, false, ErrForbidden
	}
	if id <= 0 {
		return row, false, ErrSwitchNotFound
	}
	if patch.Name != nil && (!utf8.ValidString(*patch.Name) || utf8.RuneCountInString(*patch.Name) > 255) {
		return row, false, ErrInvalidSwitchPatch
	}
	if s.DB == nil {
		return row, false, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return row, false, err
	}
	defer tx.Rollback()

	query := `SELECT sw.owner, sw.added_by, sw.name, sw.enabled, sw.notify FROM switches AS sw WHERE sw.id = ? AND ` + switchAvailability
	args := []any{id}
	if p.Role != "admin" {
		query += switchWriteGrant
		args = append(args, p.UserID, p.UserID)
	}
	var owner, enabled, notify int64
	var addedBy, name string
	err = tx.QueryRowContext(ctx, query+` FOR UPDATE`, args...).Scan(&owner, &addedBy, &name, &enabled, &notify)
	if errors.Is(err, sql.ErrNoRows) {
		return row, false, ErrSwitchNotFound
	}
	if err != nil {
		return row, false, err
	}
	if p.Role != "admin" && owner != p.UserID {
		return row, false, ErrSwitchNotManageable
	}
	if addedBy != "user" {
		return row, false, ErrSwitchSynced
	}

	var set []string
	var values []any
	if patch.Name != nil && *patch.Name != name {
		set = append(set, "name = ?")
		values = append(values, *patch.Name)
	}
	if patch.Disable && enabled != 0 {
		set = append(set, "enabled = 0")
	}
	if patch.DisableNotification && notify != 0 {
		set = append(set, "notify = 0")
	}
	changed := len(set) != 0
	if changed {
		set = append(set, "updated_at = ?")
		values = append(values, now.Unix(), id)
		if _, err := tx.ExecContext(ctx, `UPDATE switches SET `+strings.Join(set, ", ")+` WHERE id = ?`, values...); err != nil {
			return row, false, err
		}
	}

	projection, args := switchProjection(p)
	rows, err := readSwitchRows(ctx, tx, projection+`sw.id = ?`, append(args, id))
	if err != nil {
		return row, false, err
	}
	if len(rows) != 1 {
		return row, false, ErrSwitchNotFound
	}
	if err := tx.Commit(); err != nil {
		return row, false, err
	}
	return rows[0], changed, nil
}
