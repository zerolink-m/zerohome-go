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

type SwitchEdit struct {
	ID    int64
	Patch SwitchPatch
}

type SwitchPatchResult struct {
	Switch  SwitchMetadata
	Changed bool
	Err     error
}

func (s Store) PatchSwitch(ctx context.Context, p Principal, id int64, patch SwitchPatch, now time.Time) (SwitchMetadata, bool, error) {
	rows, err := s.PatchSwitches(ctx, p, []SwitchEdit{{ID: id, Patch: patch}}, false, now)
	if err != nil {
		return SwitchMetadata{}, false, err
	}
	return rows[0].Switch, rows[0].Changed, nil
}

// PatchSwitches holds each visible row lock through commit. Partial execution
// skips only visibility and permission failures detected before mutation.
func (s Store) PatchSwitches(ctx context.Context, p Principal, edits []SwitchEdit, partial bool, now time.Time) ([]SwitchPatchResult, error) {
	if p.UserID <= 0 || p.Role != "user" && p.Role != "admin" {
		return nil, ErrForbidden
	}
	if len(edits) == 0 || len(edits) > MaxSwitchBulk {
		return nil, ErrInvalidSwitchPatch
	}
	seen := make(map[int64]bool, len(edits))
	if edits[0].ID <= 0 && !partial {
		return nil, ErrSwitchNotFound
	}
	for _, edit := range edits {
		name := edit.Patch.Name
		if seen[edit.ID] || name != nil && (!utf8.ValidString(*name) || utf8.RuneCountInString(*name) > 255) {
			return nil, ErrInvalidSwitchPatch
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
	results := make([]SwitchPatchResult, len(edits))
	succeeded := 0
	for i, edit := range edits {
		changed, err := patchSwitchTx(ctx, tx, p, edit.ID, edit.Patch, now)
		if err != nil {
			if !partial || (err != ErrSwitchNotFound && err != ErrSwitchNotManageable && err != ErrSwitchSynced) {
				return nil, err
			}
			results[i].Err = err
			continue
		}
		results[i].Changed = changed
		succeeded++
	}
	if succeeded == 0 {
		return results, nil
	}
	// Establish the repeatable-read snapshot only after locking all edited rows.
	projection, args := switchProjection(p)
	for i, edit := range edits {
		if results[i].Err != nil {
			continue
		}
		rows, err := readSwitchRows(ctx, tx, projection+`sw.id = ?`, append(args, edit.ID))
		if err != nil {
			return nil, err
		}
		if len(rows) != 1 || rows[0].ID != edit.ID || rows[0].Owner <= 0 || p.Role != "admin" && rows[0].Owner != p.UserID || rows[0].Notify == nil {
			return nil, errors.New("invalid switch patch projection")
		}
		results[i].Switch = rows[0]
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return results, nil
}

func patchSwitchTx(ctx context.Context, tx *sql.Tx, p Principal, id int64, patch SwitchPatch, now time.Time) (bool, error) {
	if id <= 0 {
		return false, ErrSwitchNotFound
	}
	query := `SELECT sw.owner, sw.added_by, sw.name, sw.enabled, sw.notify FROM switches AS sw WHERE sw.id = ? AND ` + switchAvailability
	args := []any{id}
	if p.Role != "admin" {
		query += switchWriteGrant
		args = append(args, p.UserID, p.UserID)
	}
	var owner, enabled, notify int64
	var addedBy, name string
	err := tx.QueryRowContext(ctx, query+` FOR UPDATE`, args...).Scan(&owner, &addedBy, &name, &enabled, &notify)
	if errors.Is(err, sql.ErrNoRows) {
		return false, ErrSwitchNotFound
	}
	if err != nil {
		return false, err
	}
	if p.Role != "admin" && owner != p.UserID {
		return false, ErrSwitchNotManageable
	}
	if addedBy != "user" {
		return false, ErrSwitchSynced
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
			return false, err
		}
	}

	return changed, nil
}
