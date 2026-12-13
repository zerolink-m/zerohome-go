package store

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"strconv"
)

const ErrSwitchDeleteLocked Error = "switch is outside the quiescent local delete scope"

// Only the explicitly local protocol or an unconfigured switch is eligible.
// A custom URL may point anywhere; don't inspect or resolve it during DELETE.
const lockSwitchForDelete = `SELECT sw.owner, sw.added_by, sw.enabled, sw.notify, sw.state,
 (sw.connection_id IS NOT NULL OR sw.external_id IS NOT NULL OR sw.external_switch_channel IS NOT NULL OR sw.is_main <> 0 OR sw.parent IS NOT NULL),
 (COALESCE(CAST(sw.control_protocol AS BINARY) = 'tuya_local', FALSE) OR
  (sw.control_protocol IS NULL AND (sw.control_metadata IS NULL OR JSON_TYPE(sw.control_metadata) = 'NULL')))
 FROM switches AS sw WHERE sw.id = ? AND ` + switchAvailability

const (
	lockSwitchChildren = `SELECT 1 FROM switches WHERE parent = ? LIMIT 1 FOR UPDATE`
	lockSwitchJobs     = `SELECT 1 FROM notification_jobs WHERE device_type = 'switches' AND device_id = ?
 AND CAST(state AS BINARY) NOT IN ('sent', 'failed') LIMIT 1 FOR UPDATE`
)

// DeleteSwitch implements the local subset of single DELETE in the pinned
// app/routers/switches.py. Run only on an isolated deployment without Python,
// provider, or notification workers: SQL cannot stop in-flight external work.
func (s Store) DeleteSwitch(ctx context.Context, p Principal, id int64) error {
	_, err := s.DeleteSwitches(ctx, p, []int64{id}, false)
	return err
}

// DeleteSwitches keeps request order for first-error semantics. In partial mode
// only pre-mutation policy failures are recoverable; any SQL failure rolls back
// the entire batch. Each result corresponds to one input position.
func (s Store) DeleteSwitches(ctx context.Context, p Principal, ids []int64, partial bool) ([]error, error) {
	if p.UserID <= 0 || p.Role != "user" && p.Role != "admin" {
		return nil, ErrForbidden
	}
	if len(ids) == 0 || len(ids) > MaxSwitchBulk {
		return nil, ErrInvalidPage
	}
	if !partial && (ids[0] <= 0 || ids[0] > math.MaxInt32) {
		return nil, ErrSwitchNotFound
	}
	if s.DB == nil {
		return nil, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	results := make([]error, len(ids))
	succeeded := 0
	for i, id := range ids {
		err := deleteSwitchTx(ctx, tx, p, id)
		if err == nil {
			succeeded++
			continue
		}
		if !partial {
			return nil, err
		}
		switch err {
		case ErrSwitchNotFound, ErrSwitchNotManageable, ErrSwitchSynced, ErrSwitchDeleteLocked:
			results[i] = err
		default:
			return nil, err
		}
	}
	if succeeded > 0 {
		if err := tx.Commit(); err != nil {
			return nil, err
		}
	}
	return results, nil
}

func deleteSwitchTx(ctx context.Context, tx *sql.Tx, p Principal, id int64) error {
	if id <= 0 || id > math.MaxInt32 {
		return ErrSwitchNotFound
	}

	query, args := lockSwitchForDelete, []any{id}
	if p.Role != "admin" {
		query += switchWriteGrant
		args = append(args, p.UserID, p.UserID)
	}
	var owner, enabled, notify, state int64
	var addedBy string
	var linked, local bool
	err := tx.QueryRowContext(ctx, query+` FOR UPDATE`, args...).Scan(&owner, &addedBy, &enabled, &notify, &state, &linked, &local)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrSwitchNotFound
	}
	if err != nil {
		return err
	}
	if p.Role != "admin" && owner != p.UserID {
		return ErrSwitchNotManageable
	}
	if addedBy == "auto" {
		return ErrSwitchSynced
	}
	if addedBy != "user" || enabled != 0 || notify != 0 || state != 0 || linked || !local {
		return ErrSwitchDeleteLocked
	}

	// Use current locking reads, including for absent matches. In particular,
	// never let the self-referential ON DELETE CASCADE remove a child, even if
	// this row is incorrectly marked as a standalone switch.
	for _, check := range []string{lockSwitchChildren, lockSwitchJobs} {
		var present int
		err := tx.QueryRowContext(ctx, check, id).Scan(&present)
		if err == nil {
			return ErrSwitchDeleteLocked
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}

	// Exactly the pinned polymorphic cleanup; preserve push settings and job
	// history. These tables intentionally have no switch foreign key.
	for _, stmt := range []string{
		`DELETE FROM invitations WHERE device_type = 'switches' AND device_id = ?`,
		`DELETE FROM sharings WHERE device_type = 'switches' AND device_id = ?`,
		`DELETE FROM favorites WHERE device_type = 'switches' AND device_id = ? AND CAST(device_type AS BINARY) = 'switches'`,
	} {
		if _, err := tx.ExecContext(ctx, stmt, id); err != nil {
			return err
		}
	}
	tile := "switch:" + strconv.FormatInt(id, 10)
	if _, err := tx.ExecContext(ctx, `DELETE FROM user_tile_layout WHERE area = 'switches' AND tile_key = ?
 AND CAST(area AS BINARY) = 'switches' AND CAST(tile_key AS BINARY) = ?`, tile, tile); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `DELETE FROM switches WHERE id = ? AND owner = ?`, id, owner)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return errors.New("switch delete did not affect exactly one row")
	}
	return nil
}
