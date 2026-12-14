package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/go-sql-driver/mysql"
)

const (
	ErrInvitationWriteNotFound         Error = "invitation not found"
	ErrInvitationWriteDeviceNotFound   Error = "invitation device not found"
	ErrInvitationWriteConnectionAbsent Error = "invitation connection not found"
	ErrInvitationWriteRecipientAbsent  Error = "invitation recipient not found"
	ErrInvitationWriteDuplicate        Error = "invitation already exists"
	ErrInvitationWriteCovered          Error = "invitation already covered by connection access"
	ErrInvitationWriteOwner            Error = "cannot invite the owner"
	ErrInvitationWriteInvalid          Error = "invalid invitation"
	ErrInvitationWriteForbidden        Error = "invitation mutation is forbidden"
)

type NewInvitation struct {
	DeviceType string
	DeviceID   int64
	Email      string
}

// InvitationWrite is the public mutation result. Recipient IDs are private.
type InvitationWrite struct {
	ID         int64  `json:"id"`
	DeviceType string `json:"device_type"`
	DeviceID   int64  `json:"device_id"`
	Email      string `json:"email"`
	InvitedBy  int64  `json:"invited_by"`
	Status     string `json:"status"`
	AddedAt    int64  `json:"added_at"`
	UpdatedAt  *int64 `json:"updated_at"`
}

type invitationWriteRow struct {
	InvitationWrite
	recipient sql.NullInt64
}

func (r invitationWriteRow) isRecipient(uid int64, email string) bool {
	if r.recipient.Valid {
		return r.recipient.Int64 == uid
	}
	return invitationLowerEmail(r.Email) == invitationLowerEmail(email)
}

func validInvitationWriteDevice(kind string) bool {
	return kind == "cams" || kind == "switches" || kind == "connections"
}

const invitationWriteColumns = `SELECT id, device_type, device_id, email, invited_by, status, invited_at, responded_at, recipient_id FROM invitations WHERE id = ?`

func selectInvitationWrite(ctx context.Context, tx *sql.Tx, id int64, lock bool) (invitationWriteRow, error) {
	q := invitationWriteColumns
	if lock {
		q += ` FOR UPDATE`
	}
	var row invitationWriteRow
	err := tx.QueryRowContext(ctx, q, id).Scan(&row.ID, &row.DeviceType, &row.DeviceID, &row.Email, &row.InvitedBy,
		&row.Status, &row.AddedAt, &row.UpdatedAt, &row.recipient)
	if errors.Is(err, sql.ErrNoRows) {
		return row, ErrInvitationWriteNotFound
	}
	return row, err
}

// Invitation mutations synchronize with connection lifecycle writes before
// locking any child or invitation row. If the device's binding changed while
// obtaining locks, restart rather than acquire a new parent out of order.
var errInvitationTargetMoved = errors.New("invitation target binding changed while locking")

type invitationWriteTarget struct {
	owner, connection, connectionOwner int64
}

func invitationWriteConnectionID(ctx context.Context, tx *sql.Tx, kind string, id int64) (int64, error) {
	q := `SELECT r.connection_id FROM cams AS c JOIN connection_resources AS r ON r.id = c.connection_resource_id
		WHERE c.id = ? AND r.resource_type = 'camera'`
	switch kind {
	case "connections":
		return id, nil
	case "switches":
		q = `SELECT connection_id FROM switches WHERE id = ? AND added_by = 'auto'`
	}
	return invitationWriteOptionalID(tx.QueryRowContext(ctx, q, id))
}

func invitationWriteOptionalID(row *sql.Row) (int64, error) {
	var id sql.NullInt64
	err := row.Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return id.Int64, err
}

func lockInvitationWriteTarget(ctx context.Context, tx *sql.Tx, kind string, id int64) (invitationWriteTarget, error) {
	var out invitationWriteTarget
	if !validInvitationWriteDevice(kind) {
		return out, ErrInvitationWriteInvalid
	}
	connection, err := invitationWriteConnectionID(ctx, tx, kind, id)
	if err != nil {
		return out, err
	}
	if connection != 0 {
		out.connectionOwner, err = invitationWriteOptionalID(tx.QueryRowContext(ctx, `SELECT uid FROM connections WHERE id = ? FOR UPDATE`, connection))
		if err != nil {
			return out, err
		}
		if out.connectionOwner != 0 {
			out.connection = connection
		}
	}
	if kind == "connections" {
		out.owner = out.connectionOwner
		return out, nil
	}
	lock := `SELECT owner FROM cams WHERE id = ? FOR UPDATE`
	if kind == "switches" {
		lock = `SELECT owner FROM switches WHERE id = ? FOR UPDATE`
	}
	out.owner, err = invitationWriteOptionalID(tx.QueryRowContext(ctx, lock, id))
	if err != nil || out.owner == 0 {
		return out, err
	}
	// READ COMMITTED makes the second lookup see a binding changed by a
	// transaction that held the parent or device lock before us.
	current, err := invitationWriteConnectionID(ctx, tx, kind, id)
	if err != nil {
		return out, err
	}
	if current != connection {
		return out, errInvitationTargetMoved
	}
	if out.owner != out.connectionOwner {
		out.connection, out.connectionOwner = 0, 0
	}
	return out, nil
}

func (s Store) invitationWriteTx(ctx context.Context, p Principal, f func(*sql.Tx) error) error {
	if p.UserID <= 0 {
		return ErrInvitationWriteForbidden
	}
	if s.DB == nil {
		return ErrNoDB
	}
	for attempt := 0; attempt < 3; attempt++ {
		tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			return fmt.Errorf("begin invitation mutation: %w", err)
		}
		err = func() error {
			defer tx.Rollback()
			if err := f(tx); err != nil {
				return err
			}
			return tx.Commit()
		}()
		if !errors.Is(err, errInvitationTargetMoved) {
			return err
		}
	}
	return errInvitationTargetMoved
}

// Normalize case but compare bytes: the database's normal collation may fold
// accents and must not select a different account or consume its invitation.
const invitationWriteEmailBytes = `CAST(LOWER(email) AS BINARY) = CAST(? AS BINARY)`

func invitationWriteRecipient(ctx context.Context, tx *sql.Tx, row invitationWriteRow) (id int64, email string, err error) {
	if row.recipient.Valid {
		err = tx.QueryRowContext(ctx, `SELECT id, email FROM users WHERE id = ? LOCK IN SHARE MODE`, row.recipient.Int64).Scan(&id, &email)
	} else {
		key := invitationLowerEmail(row.Email)
		err = tx.QueryRowContext(ctx, `SELECT id, email FROM users WHERE `+invitationWriteEmailBytes+` LIMIT 1 LOCK IN SHARE MODE`, key).Scan(&id, &email)
	}
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return
}

func invitationWriteActor(ctx context.Context, tx *sql.Tx, p Principal, lock bool) (email string, admin bool, err error) {
	q := `SELECT email, role FROM users WHERE id = ?`
	if lock {
		q += ` LOCK IN SHARE MODE`
	}
	var role string
	err = tx.QueryRowContext(ctx, q, p.UserID).Scan(&email, &role)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrUserNotFound
	}
	return email, p.Role == "admin" && role == "admin", err
}

func invitationWriteCheckCoverage(ctx context.Context, tx *sql.Tx, connectionID, recipientID int64) error {
	if connectionID == 0 || recipientID == 0 {
		return nil
	}
	id, err := invitationWriteOptionalID(tx.QueryRowContext(ctx, `SELECT id FROM invitations WHERE device_type = 'connections'
		AND device_id = ? AND recipient_id = ? AND status = 'accepted' FOR UPDATE`, connectionID, recipientID))
	if err == nil && id != 0 {
		return ErrInvitationWriteCovered
	}
	return err
}

func invitationWriteDBError(err error) error {
	var dbErr *mysql.MySQLError
	if errors.As(err, &dbErr) {
		switch dbErr.Number {
		case 1062:
			return ErrInvitationWriteDuplicate
		case 1452:
			return ErrInvitationWriteInvalid
		}
	}
	return err
}

func (s Store) CreateInvitation(ctx context.Context, p Principal, input NewInvitation, now time.Time) (InvitationWrite, error) {
	if !validInvitationWriteDevice(input.DeviceType) || !validCredentialLength(input.Email, 255) {
		return InvitationWrite{}, ErrInvitationWriteInvalid
	}
	email := invitationLowerEmail(input.Email)
	var result InvitationWrite
	err := s.invitationWriteTx(ctx, p, func(tx *sql.Tx) error {
		target, err := lockInvitationWriteTarget(ctx, tx, input.DeviceType, input.DeviceID)
		if err != nil {
			return err
		}
		if target.owner == 0 {
			return ErrInvitationWriteDeviceNotFound
		}
		actorEmail, admin, err := invitationWriteActor(ctx, tx, p, true)
		if err != nil {
			return err
		}
		if !admin && target.owner != p.UserID {
			return ErrInvitationWriteForbidden
		}
		ownerEmail := actorEmail
		if target.owner != p.UserID {
			if err := tx.QueryRowContext(ctx, `SELECT email FROM users WHERE id = ? LOCK IN SHARE MODE`, target.owner).Scan(&ownerEmail); err != nil {
				return err
			}
		}
		if invitationLowerEmail(ownerEmail) == email {
			return ErrInvitationWriteOwner
		}
		var recipientID int64
		if target.connection != 0 {
			recipientID, _, err = invitationWriteRecipient(ctx, tx, invitationWriteRow{InvitationWrite: InvitationWrite{Email: email}})
			if err != nil {
				return err
			}
			if recipientID == target.owner {
				return ErrInvitationWriteOwner
			}
			if err := invitationWriteCheckCoverage(ctx, tx, target.connection, recipientID); err != nil {
				return err
			}
		}
		var boundRecipient sql.NullInt64
		if input.DeviceType == "connections" && recipientID != 0 {
			boundRecipient = sql.NullInt64{Int64: recipientID, Valid: true}
		}
		duplicate, err := invitationWriteOptionalID(tx.QueryRowContext(ctx, `SELECT id FROM invitations WHERE device_type = ?
			AND device_id = ? AND (LOWER(email) = ? OR recipient_id = ?) LIMIT 1 FOR UPDATE`,
			input.DeviceType, input.DeviceID, email, boundRecipient))
		if err != nil {
			return err
		}
		if duplicate != 0 {
			return ErrInvitationWriteDuplicate
		}
		// These two unique keys also cover races with other writers: device +
		// email, and connection + non-NULL recipient ID (even after rename).
		res, err := tx.ExecContext(ctx, `INSERT INTO invitations (device_type, device_id, email, recipient_id, invited_by, status, invited_at)
			VALUES (?, ?, ?, ?, ?, 'pending', ?)`, input.DeviceType, input.DeviceID, email, boundRecipient, p.UserID, now.Unix())
		if err != nil {
			return invitationWriteDBError(err)
		}
		id, err := res.LastInsertId()
		if err != nil {
			return err
		}
		result = InvitationWrite{ID: id, DeviceType: input.DeviceType, DeviceID: input.DeviceID, Email: email,
			InvitedBy: p.UserID, Status: "pending", AddedAt: now.Unix()}
		return nil
	})
	if err != nil {
		return InvitationWrite{}, err
	}
	return result, nil
}

func lockedInvitationWrite(ctx context.Context, tx *sql.Tx, p Principal, id int64) (row invitationWriteRow, target invitationWriteTarget, recipient, admin bool, err error) {
	candidate, err := selectInvitationWrite(ctx, tx, id, false)
	if err != nil {
		return
	}
	email, admin, err := invitationWriteActor(ctx, tx, p, false)
	if err != nil {
		return
	}
	if !admin && candidate.InvitedBy != p.UserID && !candidate.isRecipient(p.UserID, email) {
		if candidate.DeviceType != "connections" {
			err = ErrInvitationWriteNotFound
			return
		}
		var owner int64
		owner, err = invitationWriteOptionalID(tx.QueryRowContext(ctx, `SELECT uid FROM connections WHERE id = ?`, candidate.DeviceID))
		if err != nil {
			return
		}
		if owner != p.UserID {
			err = ErrInvitationWriteNotFound
			return
		}
	}
	target, err = lockInvitationWriteTarget(ctx, tx, candidate.DeviceType, candidate.DeviceID)
	if err != nil {
		return
	}
	row, err = selectInvitationWrite(ctx, tx, id, true)
	if err != nil {
		return
	}
	if row.DeviceID != candidate.DeviceID || row.DeviceType != candidate.DeviceType {
		err = errInvitationTargetMoved
		return
	}
	email, admin, err = invitationWriteActor(ctx, tx, p, true)
	if err != nil {
		return
	}
	recipient = row.isRecipient(p.UserID, email)
	if !admin && row.InvitedBy != p.UserID && !recipient && !(row.DeviceType == "connections" && target.owner == p.UserID) {
		err = ErrInvitationWriteNotFound
	}
	return
}

const consumeCoveredDeviceInvitations = `DELETE FROM invitations WHERE ` + invitationWriteEmailBytes + ` AND (
	(device_type = 'cams' AND device_id IN (
		SELECT c.id FROM cams AS c JOIN connection_resources AS r ON r.id = c.connection_resource_id
		WHERE r.connection_id = ? AND r.resource_type = 'camera' AND c.owner = ?))
	OR (device_type = 'switches' AND device_id IN (
		SELECT s.id FROM switches AS s WHERE s.connection_id = ? AND s.owner = ? AND s.added_by = 'auto')))`

func (s Store) AcceptInvitation(ctx context.Context, p Principal, id int64, now time.Time) (InvitationWrite, bool, error) {
	var result InvitationWrite
	var changed bool
	err := s.invitationWriteTx(ctx, p, func(tx *sql.Tx) error {
		row, target, isRecipient, admin, err := lockedInvitationWrite(ctx, tx, p, id)
		if err != nil {
			return err
		}
		if !admin && !isRecipient {
			return ErrInvitationWriteForbidden
		}
		connection := row.DeviceType == "connections"
		if connection && target.connection == 0 {
			return ErrInvitationWriteConnectionAbsent
		}
		if target.owner == 0 {
			return ErrInvitationWriteDeviceNotFound
		}
		changed = row.Status != "accepted"
		if changed || !connection {
			recipientID, email, err := invitationWriteRecipient(ctx, tx, row)
			if err != nil {
				return err
			}
			if !admin && recipientID != p.UserID {
				return ErrInvitationWriteForbidden
			}
			if err := invitationWriteCheckCoverage(ctx, tx, target.connection, recipientID); err != nil {
				return err
			}
			// Even an admin must not activate a direct grant for an absent
			// account or for a bound account whose email no longer matches.
			if changed {
				if recipientID == 0 || (!connection && invitationLowerEmail(email) != invitationLowerEmail(row.Email)) {
					return ErrInvitationWriteRecipientAbsent
				}
				row.recipient = sql.NullInt64{Int64: recipientID, Valid: true}
			}
			if connection {
				if recipientID == target.owner {
					return ErrInvitationWriteOwner
				}
				if _, err := tx.ExecContext(ctx, consumeCoveredDeviceInvitations, invitationLowerEmail(email),
					target.connection, target.owner, target.connection, target.owner); err != nil {
					return err
				}
			}
		}
		if changed {
			ts := now.Unix()
			if _, err := tx.ExecContext(ctx, `UPDATE invitations SET status = 'accepted', recipient_id = ?, responded_at = ? WHERE id = ?`,
				row.recipient, ts, id); err != nil {
				return invitationWriteDBError(err)
			}
			row.Status, row.UpdatedAt = "accepted", &ts
		}
		result = row.InvitationWrite
		return nil
	})
	if err != nil {
		return InvitationWrite{}, false, err
	}
	return result, changed, nil
}

// DeclineInvitation removes the grant just like deletion, but only the
// recipient or an admin may perform the decline action.
func (s Store) DeclineInvitation(ctx context.Context, p Principal, id int64) error {
	return s.deleteInvitationWrite(ctx, p, id, true)
}

func (s Store) DeleteInvitation(ctx context.Context, p Principal, id int64) error {
	return s.deleteInvitationWrite(ctx, p, id, false)
}

func (s Store) deleteInvitationWrite(ctx context.Context, p Principal, id int64, decline bool) error {
	return s.invitationWriteTx(ctx, p, func(tx *sql.Tx) error {
		_, _, recipient, admin, err := lockedInvitationWrite(ctx, tx, p, id)
		if err != nil {
			return err
		}
		// For DELETE, visibility itself is the authorization (admin, sender,
		// recipient, or current owner of the invited connection).
		if decline && !admin && !recipient {
			return ErrInvitationWriteForbidden
		}
		_, err = tx.ExecContext(ctx, `DELETE FROM invitations WHERE id = ?`, id)
		return err
	})
}
