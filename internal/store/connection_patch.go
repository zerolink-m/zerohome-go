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
	ErrConnectionNotManageable Error = "connection can be modified only by its owner or an admin"
	ErrInvalidConnectionPatch  Error = "invalid connection metadata patch"
	ErrConnectionPatchLocked   Error = "credential replacement requires a disabled connection"
	MaxConnectionNameLength          = 255
)

// A replacement is a complete validated snapshot, never a partial secret merge.
type ConnectionPatch struct {
	Name        *string
	replacement *DisabledConnection
}

func (patch *ConnectionPatch) ReplaceCredentials(meta map[string]any) error {
	provider := "tuya_cloud"
	if _, ok := meta["contract"]; ok {
		provider = "ufanet-smart-home"
	} else {
		for _, key := range []string{"access_id", "access_secret"} {
			if v, _ := meta[key].(string); strings.TrimSpace(v) == "" {
				return ErrInvalidConnectionPatch
			}
		}
	}
	input, err := connectionPayload(provider, meta)
	if err != nil {
		return ErrInvalidConnectionPatch
	}
	patch.replacement = &input
	return nil
}

func (patch ConnectionPatch) MatchesReplacement(p Principal, row ConnectionMetadata, changed bool) bool {
	if patch.replacement == nil {
		return true
	}
	input := *patch.replacement
	input.name = row.Name
	if patch.Name != nil {
		input.name = *patch.Name
	}
	return changed && input.Matches(p, row)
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
		if edit.Patch.replacement != nil && (partial || len(edits) != 1) {
			return nil, ErrInvalidConnectionPatch
		}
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
		if edit.Patch.replacement != nil {
			if err := replaceConnectionCredentials(ctx, tx, p.UserID, edit, now.Unix()); err != nil {
				return nil, err
			}
			results[i].Changed = true
			succeeded = append(succeeded, edit.ID)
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
		if row.ID != edits[i].ID || !edits[i].Patch.MatchesReplacement(p, row, results[i].Changed) {
			return nil, Error("invalid credential replacement projection")
		}
		results[i].Connection = row
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return results, nil
}

// Lock in sync order. An admin or invite never substitutes for the owner.
func replaceConnectionCredentials(ctx context.Context, tx *sql.Tx, owner int64, edit ConnectionEdit, at int64) error {
	var provider, name string
	var enabled int64
	err := tx.QueryRowContext(ctx, `SELECT provider, name, enabled FROM connections WHERE id = ? AND uid = ? FOR UPDATE`, edit.ID, owner).Scan(&provider, &name, &enabled)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrConnectionNotFound
	}
	if err != nil {
		return Error("lock connection for credential replacement")
	}
	if enabled != 0 {
		return ErrConnectionPatchLocked
	}
	input := edit.Patch.replacement
	if provider != input.provider {
		return ErrInvalidConnectionPatch
	}
	if edit.Patch.Name != nil {
		name = *edit.Patch.Name
	}
	box, err := connectionBox()
	if err != nil {
		return ErrConnectionKeyUnavailable
	}
	// Authenticate the previous envelope before overwriting it, including on
	// deployments with a well-formed but incorrect key.
	var old sql.NullString
	if err := tx.QueryRowContext(ctx, `SELECT credentials FROM connection_credentials WHERE connection_id = ? FOR UPDATE`, edit.ID).Scan(&old); err != nil {
		return ErrConnectionKeyUnavailable
	}
	plain, err := openConnectionCredentials(box, old, owner, edit.ID, provider)
	if err != nil {
		return ErrConnectionKeyUnavailable
	}
	clear(plain)
	sealed, err := input.seal(box, owner, edit.ID)
	if err != nil {
		return ErrConnectionKeyUnavailable
	}
	// Both manual and leased sync compare this revision under lock before
	// writing inventory, even if re-enabled within the same second.
	res, err := tx.ExecContext(ctx, `UPDATE connections SET name = ?, meta = ?, status = 'unknown', last_checked_at = NULL,
		last_synced_at = NULL, last_sync_error = NULL, updated_at = ?, sync_revision = sync_revision + 1
		WHERE id = ? AND uid = ? AND enabled = 0 AND sync_revision >= 0`, name, string(input.public), at, edit.ID, owner)
	if err != nil {
		return Error("update connection metadata")
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return Error("connection metadata not updated")
	}
	res, err = tx.ExecContext(ctx, `UPDATE connection_credentials SET credentials = ?, updated_at = ? WHERE connection_id = ?`, string(sealed), at, edit.ID)
	if err != nil {
		return Error("update connection credentials")
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return Error("connection credentials not updated")
	}
	return nil
}
