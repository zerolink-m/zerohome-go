package store

import (
	"context"
	"database/sql"
	"slices"
	"strings"
)

type invitationDeleteScope struct {
	kind string
	id   int64
}

func invitationBulkRecipient(row invitationWriteRow, uid int64, lowerEmail string) bool {
	// Use Python's full lowercase mapping, not Go's simple rune mapping:
	// dotted capital I must not authorize plain i in an unbound address.
	if row.recipient.Valid {
		return row.recipient.Int64 == uid
	}
	return invitationLowerEmail(row.Email) == lowerEmail
}

// DeleteInvitations removes the entire batch in one transaction. Partial deletion
// calls it for each item so both modes share the same authorization checks.
func (s Store) DeleteInvitations(ctx context.Context, p Principal, ids []int64) error {
	if len(ids) == 0 || len(ids) > MaxInvitationBulk {
		return ErrInvitationWriteInvalid
	}
	lockIDs := slices.Clone(ids)
	slices.Sort(lockIDs)
	lockIDs = slices.Compact(lockIDs)
	return s.invitationWriteTx(ctx, p, func(tx *sql.Tx) error {
		candidates := make(map[int64]invitationDeleteScope, len(lockIDs))
		owners := make(map[int64]int64)
		var lowerEmail string
		var admin bool
		// Check visibility without taking locks on invitations the actor cannot see.
		for _, id := range ids {
			if id < 0 {
				return ErrInvitationWriteNotFound
			}
			if _, ok := candidates[id]; ok {
				continue
			}
			row, err := selectInvitationWrite(ctx, tx, id, false)
			if err != nil {
				return err
			}
			if len(candidates) == 0 {
				var email string
				email, admin, err = invitationWriteActor(ctx, tx, p, false)
				if err != nil {
					return err
				}
				lowerEmail = invitationLowerEmail(email)
			}
			if !admin && row.InvitedBy != p.UserID && !invitationBulkRecipient(row, p.UserID, lowerEmail) {
				if row.DeviceType != "connections" {
					return ErrInvitationWriteNotFound
				}
				owner, err := invitationWriteOptionalID(tx.QueryRowContext(ctx, `SELECT uid FROM connections WHERE id = ?`, row.DeviceID))
				if err != nil {
					return err
				}
				if owner != p.UserID {
					return ErrInvitationWriteNotFound
				}
			}
			if !validInvitationWriteDevice(row.DeviceType) {
				return ErrInvitationWriteInvalid
			}
			candidates[id] = invitationDeleteScope{row.DeviceType, row.DeviceID}
		}

		// The Python endpoint sorts its initial connection locks but can then
		// acquire a newly discovered parent mid-batch. Lock every parent first,
		// then the children, then invitations, deterministically at each level.
		// If a binding or invitation scope moved, roll back and restart from
		// discovery rather than acquire any additional locks out of order.
		bindings := make(map[invitationDeleteScope]int64, len(candidates))
		var parents []int64
		var children []invitationDeleteScope
		for _, id := range lockIDs {
			scope := candidates[id]
			if _, ok := bindings[scope]; ok {
				continue
			}
			parent, err := invitationWriteConnectionID(ctx, tx, scope.kind, scope.id)
			if err != nil {
				return err
			}
			bindings[scope] = parent
			if parent != 0 {
				parents = append(parents, parent)
			}
			if scope.kind != "connections" {
				children = append(children, scope)
			}
		}
		slices.Sort(parents)
		for _, parent := range slices.Compact(parents) {
			owner, err := invitationWriteOptionalID(tx.QueryRowContext(ctx, `SELECT uid FROM connections WHERE id = ? FOR UPDATE`, parent))
			if err != nil {
				return err
			}
			owners[parent] = owner
		}
		slices.SortFunc(children, func(a, b invitationDeleteScope) int {
			if a.kind != b.kind {
				return strings.Compare(a.kind, b.kind)
			}
			if a.id < b.id {
				return -1
			}
			if a.id > b.id {
				return 1
			}
			return 0
		})
		for _, scope := range children {
			query := `SELECT owner FROM cams WHERE id = ? FOR UPDATE`
			if scope.kind == "switches" {
				query = `SELECT owner FROM switches WHERE id = ? FOR UPDATE`
			}
			if _, err := invitationWriteOptionalID(tx.QueryRowContext(ctx, query, scope.id)); err != nil {
				return err
			}
			current, err := invitationWriteConnectionID(ctx, tx, scope.kind, scope.id)
			if err != nil {
				return err
			}
			if current != bindings[scope] {
				return errInvitationTargetMoved
			}
		}

		// Hold the actor's current role/email stable before locking invitation
		// rows, which may be cascaded by a concurrent user deletion.
		email, admin, err := invitationWriteActor(ctx, tx, p, true)
		if err != nil {
			return err
		}
		lowerEmail = invitationLowerEmail(email)
		rows := make(map[int64]invitationWriteRow, len(lockIDs))
		for _, id := range lockIDs {
			row, err := selectInvitationWrite(ctx, tx, id, true)
			if err != nil {
				return err
			}
			if (invitationDeleteScope{row.DeviceType, row.DeviceID}) != candidates[id] {
				return errInvitationTargetMoved
			}
			rows[id] = row
		}
		// A stale token or preflight result cannot authorize deletion.
		for _, id := range ids {
			row := rows[id]
			if !admin && row.InvitedBy != p.UserID && !invitationBulkRecipient(row, p.UserID, lowerEmail) &&
				!(row.DeviceType == "connections" && owners[row.DeviceID] == p.UserID) {
				return ErrInvitationWriteNotFound
			}
		}
		for _, id := range lockIDs {
			if _, err := tx.ExecContext(ctx, `DELETE FROM invitations WHERE id = ?`, id); err != nil {
				return err
			}
		}
		return nil
	})
}
