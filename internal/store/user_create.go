package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

const MaxUserCreateBulk = 100

const insertCreatedUser = `INSERT INTO users (name, surname, email, password, role, local_connections_allowed, added_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)`

// NewUser holds validated creation fields. Password is plaintext input and must
// not be logged or included in a response.
type NewUser struct {
	Name, Surname, Email, Password, Role string
	LocalConnectionsAllowed              bool
}

// UserEmailConflict records which normalized email was unavailable.
// Error deliberately omits the email, so logging the error does not expose it.
type UserEmailConflict struct{ Email string }

func (*UserEmailConflict) Error() string { return ErrEmailTaken.Error() }
func (*UserEmailConflict) Unwrap() error { return ErrEmailTaken }

type UserCreateResult struct {
	User UserProfile
	Err  *UserEmailConflict
}

// CreateUsers stores users without issuing sessions. Atomic mode commits all
// rows in one transaction or returns no results. Partial mode gives each row a
// transaction and reports collisions in input order; an unexpected error stops
// processing, without undoing earlier commits.
func (s Store) CreateUsers(ctx context.Context, p Principal, inputs []NewUser, partial bool, now time.Time) ([]UserCreateResult, error) {
	if p.UserID <= 0 || p.Role != "admin" {
		return nil, ErrForbidden
	}
	if len(inputs) == 0 || len(inputs) > MaxUserCreateBulk {
		return nil, errors.New("invalid number of users to create")
	}
	for _, u := range inputs {
		if !validCredentialLength(u.Name, 64) || !validCredentialLength(u.Surname, 64) ||
			!validCredentialLength(u.Email, 255) || !validCredentialLength(u.Password, 128) ||
			(u.Role != "" && u.Role != "user" && u.Role != "admin") {
			return nil, errors.New("invalid user creation fields")
		}
	}
	if s.DB == nil {
		return nil, ErrNoDB
	}
	results := make([]UserCreateResult, len(inputs))
	if !partial {
		if err := s.insertUsers(ctx, inputs, results, now.Unix()); err != nil {
			return nil, err
		}
		return results, nil
	}
	for i := range inputs {
		err := s.insertUsers(ctx, inputs[i:i+1], results[i:i+1], now.Unix())
		if err != nil && !errors.As(err, &results[i].Err) {
			return nil, err
		}
	}
	return results, nil
}

func (s Store) insertUsers(ctx context.Context, inputs []NewUser, results []UserCreateResult, ts int64) error {
	// Prepare hashes before beginning the transaction so Argon2 work doesn't
	// hold a database connection or extend the lifetime of row locks.
	hashes := make([]string, len(inputs))
	for i, u := range inputs {
		if err := acquirePasswordWork(ctx); err != nil {
			return err
		}
		hashes[i] = hashRegistrationPassword(u.Password)
		<-passwordWork
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return fmt.Errorf("begin user creation: %w", err)
	}
	defer tx.Rollback()
	for i, u := range inputs {
		role := u.Role
		if role == "" {
			role = "user"
		}
		email := strings.ToLower(u.Email)
		res, err := tx.ExecContext(ctx, insertCreatedUser, u.Name, u.Surname, email, hashes[i], role, u.LocalConnectionsAllowed, ts, ts)
		if err != nil {
			var dbErr *mysql.MySQLError
			if errors.As(err, &dbErr) && dbErr.Number == 1062 {
				return &UserEmailConflict{Email: email}
			}
			return fmt.Errorf("insert created user: %w", err)
		}
		id, err := res.LastInsertId()
		if err != nil {
			return fmt.Errorf("read created user ID: %w", err)
		}
		if id <= 0 {
			return errors.New("insert created user: invalid generated ID")
		}
		if err := guardDirectGrantEmail(ctx, tx, nil, email); err != nil {
			if errors.Is(err, ErrEmailTaken) {
				return &UserEmailConflict{Email: email}
			}
			return err
		}
		results[i].User = UserProfile{
			ID: id, Name: u.Name, Surname: u.Surname, Email: email, Role: role,
			LocalConnectionsAllowed: u.LocalConnectionsAllowed, AddedAt: ts, UpdatedAt: ts,
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit created users: %w", err)
	}
	return nil
}

// Direct camera and switch readers still authorize by email, even when an
// invitation has a recipient_id. Neither release nor claim such an address;
// a legacy NULL cannot safely be attributed to the next account. Connection
// grants follow recipient_id instead. Never rewrite an existing invitation.
//
// Run after the user write, before commit. Acceptance locks the recipient
// user too. A locking read sees current grants even in a repeatable-read
// batch; a deadlock with an invitation writer must abort, never skip the check.
// Use the schema's case-insensitive email index (conservatively reserving
// collation equivalents too), not a locking scan of every invitation.
const directGrantEmailQuery = `SELECT 1 FROM invitations
 WHERE status = 'accepted' AND device_type IN ('cams','switches')
 AND email IN (CONVERT(? USING utf8mb4) COLLATE utf8mb4_0900_ai_ci,
               CONVERT(? USING utf8mb4) COLLATE utf8mb4_0900_ai_ci)
 AND (? OR CAST(LOWER(?) AS BINARY) <> CAST(LOWER(?) AS BINARY))
 LIMIT 1 LOCK IN SHARE MODE`

func guardDirectGrantEmail(ctx context.Context, tx *sql.Tx, previous *string, email string) error {
	old := email
	if previous != nil {
		old = *previous
	}
	// Some readers lowercase in Go, others in SQL. Allow a case-only
	// edit only if both agree the address is unchanged.
	check := previous == nil || invitationLowerEmail(old) != invitationLowerEmail(email)
	var one int
	err := tx.QueryRowContext(ctx, directGrantEmailQuery, old, email, check, old, email).Scan(&one)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return nil
	case err != nil:
		return fmt.Errorf("check direct invitation email: %w", err)
	default:
		return ErrEmailTaken
	}
}
