package store

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

const (
	MaxInvitationCreateBulk = 100

	ErrInvitationBulkRepeat         Error = "repeated invitation in atomic request"
	ErrInvitationBulkPartialRepeat  Error = "repeated invitation in partial request"
	ErrInvitationBulkInsertInvalid  Error = "invalid invitation during atomic insert"
	ErrInvitationBulkInsertConflict Error = "duplicate invitation during atomic insert"
)

type InvitationCreateResult struct {
	Invitation InvitationWrite
	Err        error
}

type invitationBulkTargetKey struct {
	kind string
	id   int64
}

// CreateInvitations returns results in input order. Atomic mode never returns
// per-item errors or successful rows from a transaction that was rolled back.
func (s Store) CreateInvitations(ctx context.Context, p Principal, inputs []NewInvitation, partial bool, now time.Time) ([]InvitationCreateResult, error) {
	if len(inputs) == 0 || len(inputs) > MaxInvitationCreateBulk {
		return nil, ErrInvitationWriteInvalid
	}
	if p.UserID <= 0 {
		return nil, ErrInvitationWriteForbidden
	}
	if partial {
		rows := make([]InvitationCreateResult, 0, len(inputs))
		seen := make(map[NewInvitation]bool, len(inputs))
		for _, input := range inputs {
			input.Email = strings.ToLower(input.Email)
			if seen[input] {
				rows = append(rows, InvitationCreateResult{Err: ErrInvitationBulkPartialRepeat})
				continue
			}
			// Use the single-item transaction, including its binding retries.
			row, err := s.CreateInvitation(ctx, p, input, now)
			switch {
			case err == nil:
				seen[input] = true
			case errors.Is(err, ErrInvitationWriteDeviceNotFound), errors.Is(err, ErrInvitationWriteForbidden),
				errors.Is(err, ErrInvitationWriteOwner), errors.Is(err, ErrInvitationWriteCovered),
				errors.Is(err, ErrInvitationWriteDuplicate), errors.Is(err, ErrInvitationWriteInvalid), errors.Is(err, ErrUserNotFound):
				// Only domain errors belong in the per-item response.
			default:
				return nil, err
			}
			rows = append(rows, InvitationCreateResult{Invitation: row, Err: err})
		}
		return rows, nil
	}

	for _, input := range inputs {
		if !validInvitationWriteDevice(input.DeviceType) || !validCredentialLength(input.Email, 255) {
			return nil, ErrInvitationWriteInvalid
		}
	}
	var rows []InvitationCreateResult
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		rows, err = s.createInvitationsAtomic(ctx, p, inputs, now)
		// InnoDB explicitly rolls back deadlock victims. Do not retry other
		// failures (particularly an ambiguous COMMIT outcome).
		var dbErr *mysql.MySQLError
		if !errors.As(err, &dbErr) || dbErr.Number != 1213 || ctx.Err() != nil {
			break
		}
	}
	return rows, err
}

func (s Store) createInvitationsAtomic(ctx context.Context, p Principal, inputs []NewInvitation, now time.Time) ([]InvitationCreateResult, error) {
	rows := make([]InvitationCreateResult, 0, len(inputs))
	err := s.invitationWriteTx(ctx, p, func(tx *sql.Tx) error {
		targets, err := lockInvitationBulkCreateTargets(ctx, tx, inputs)
		if err != nil {
			return err
		}
		var actorEmail string
		var admin, actorRead bool
		seen := make(map[NewInvitation]bool, len(inputs))
		pending := make([]invitationBulkPending, 0, len(inputs))
		for _, input := range inputs {
			input.Email = strings.ToLower(input.Email)
			if seen[input] {
				return ErrInvitationBulkRepeat
			}
			target := targets[invitationBulkTargetKey{input.DeviceType, input.DeviceID}]
			if target.owner == 0 {
				return ErrInvitationWriteDeviceNotFound
			}
			if !actorRead {
				actorEmail, admin, err = invitationWriteActor(ctx, tx, p, true)
				if err != nil {
					return err
				}
				actorRead = true
			}
			item, err := prepareInvitationBulkItem(ctx, tx, p, input, target, actorEmail, admin)
			if err != nil {
				return err
			}
			seen[input] = true
			pending = append(pending, item)
		}

		// Like Python, keep the pending rows out of duplicate/coverage checks
		// until every input has been checked against the existing rows.
		rows = rows[:0]
		for _, item := range pending {
			res, err := tx.ExecContext(ctx, `INSERT INTO invitations (device_type, device_id, email, recipient_id, invited_by, status, invited_at)
				VALUES (?, ?, ?, ?, ?, 'pending', ?)`, item.DeviceType, item.DeviceID, item.Email, item.recipient, p.UserID, now.Unix())
			if err != nil {
				switch invitationWriteDBError(err) {
				case ErrInvitationWriteDuplicate, ErrInvitationWriteInvalid:
					return ErrInvitationBulkInsertInvalid
				default:
					return err
				}
			}
			id, err := res.LastInsertId()
			if err != nil {
				return err
			}
			rows = append(rows, InvitationCreateResult{Invitation: InvitationWrite{ID: id, DeviceType: item.DeviceType,
				DeviceID: item.DeviceID, Email: item.Email, InvitedBy: p.UserID, Status: "pending", AddedAt: now.Unix()}})
		}
		return nil
	})
	if errors.Is(err, ErrInvitationBulkInsertInvalid) {
		// Only a row that still exists after rollback distinguishes a real
		// conflict from two pending rows that collided under the DB collation.
		for _, input := range inputs {
			id, checkErr := invitationWriteOptionalID(s.DB.QueryRowContext(ctx, `SELECT id FROM invitations WHERE device_type = ?
				AND device_id = ? AND LOWER(email) = ? LIMIT 1`, input.DeviceType, input.DeviceID, strings.ToLower(input.Email)))
			if checkErr != nil {
				return nil, checkErr
			}
			if id != 0 {
				return nil, ErrInvitationBulkInsertConflict
			}
		}
	}
	if err != nil {
		return nil, err
	}
	return rows, nil
}

// Discover bindings before taking any locks. All parents are locked in ID
// order before any children are locked in (table, ID) order. A rebinding can
// only cause a transaction restart, never a new/out-of-order parent lock.
func lockInvitationBulkCreateTargets(ctx context.Context, tx *sql.Tx, inputs []NewInvitation) (map[invitationBulkTargetKey]invitationWriteTarget, error) {
	bindings := make(map[invitationBulkTargetKey]int64, len(inputs))
	parents := make(map[int64]int64, len(inputs))
	keys := make([]invitationBulkTargetKey, 0, len(inputs))
	var parentIDs []int64
	for _, input := range inputs {
		key := invitationBulkTargetKey{input.DeviceType, input.DeviceID}
		if _, ok := bindings[key]; ok {
			continue
		}
		id, err := invitationWriteConnectionID(ctx, tx, key.kind, key.id)
		if err != nil {
			return nil, err
		}
		keys = append(keys, key)
		bindings[key] = id
		if _, ok := parents[id]; id != 0 && !ok {
			parentIDs = append(parentIDs, id)
			parents[id] = 0
		}
	}
	slices.Sort(parentIDs)
	for _, id := range parentIDs {
		owner, err := invitationWriteOptionalID(tx.QueryRowContext(ctx, `SELECT uid FROM connections WHERE id = ? FOR UPDATE`, id))
		if err != nil {
			return nil, err
		}
		parents[id] = owner
	}
	slices.SortFunc(keys, func(a, b invitationBulkTargetKey) int {
		if order := strings.Compare(a.kind, b.kind); order != 0 {
			return order
		}
		if a.id < b.id {
			return -1
		}
		if a.id > b.id {
			return 1
		}
		return 0
	})
	targets := make(map[invitationBulkTargetKey]invitationWriteTarget, len(keys))
	for _, key := range keys {
		connection := bindings[key]
		parentOwner := parents[connection]
		if key.kind == "connections" {
			targets[key] = invitationWriteTarget{owner: parentOwner, connection: connection, connectionOwner: parentOwner}
			continue
		}
		query := `SELECT owner FROM cams WHERE id = ? FOR UPDATE`
		if key.kind == "switches" {
			query = `SELECT owner FROM switches WHERE id = ? FOR UPDATE`
		}
		owner, err := invitationWriteOptionalID(tx.QueryRowContext(ctx, query, key.id))
		if err != nil {
			return nil, err
		}
		if owner == 0 {
			continue
		}
		current, err := invitationWriteConnectionID(ctx, tx, key.kind, key.id)
		if err != nil {
			return nil, err
		}
		if current != connection {
			return nil, errInvitationTargetMoved
		}
		target := invitationWriteTarget{owner: owner}
		if owner == parentOwner {
			target.connection, target.connectionOwner = connection, parentOwner
		}
		targets[key] = target
	}
	return targets, nil
}

type invitationBulkPending struct {
	NewInvitation
	recipient sql.NullInt64
}

// The single-create entry point opens its own transaction. Reuse its lookup,
// authorization, coverage and error primitives here without nesting a commit.
func prepareInvitationBulkItem(ctx context.Context, tx *sql.Tx, p Principal, input NewInvitation, target invitationWriteTarget, actorEmail string, admin bool) (invitationBulkPending, error) {
	item := invitationBulkPending{NewInvitation: input}
	if !admin && target.owner != p.UserID {
		return item, ErrInvitationWriteForbidden
	}
	ownerEmail := actorEmail
	if target.owner != p.UserID {
		if err := tx.QueryRowContext(ctx, `SELECT email FROM users WHERE id = ? LOCK IN SHARE MODE`, target.owner).Scan(&ownerEmail); err != nil {
			return item, err
		}
	}
	if strings.ToLower(ownerEmail) == input.Email {
		return item, ErrInvitationWriteOwner
	}
	if target.connection != 0 {
		recipient, _, err := invitationWriteRecipient(ctx, tx, invitationWriteRow{InvitationWrite: InvitationWrite{Email: input.Email}})
		if err != nil {
			return item, err
		}
		if recipient == target.owner {
			return item, ErrInvitationWriteOwner
		}
		if err := invitationWriteCheckCoverage(ctx, tx, target.connection, recipient); err != nil {
			return item, err
		}
		if input.DeviceType == "connections" && recipient != 0 {
			item.recipient = sql.NullInt64{Int64: recipient, Valid: true}
		}
	}
	duplicate, err := invitationWriteOptionalID(tx.QueryRowContext(ctx, `SELECT id FROM invitations WHERE device_type = ?
		AND device_id = ? AND (LOWER(email) = ? OR recipient_id = ?) LIMIT 1 FOR UPDATE`, input.DeviceType, input.DeviceID, input.Email, item.recipient))
	if err == nil && duplicate != 0 {
		err = ErrInvitationWriteDuplicate
	}
	return item, err
}
