package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

// UserPatch contains validated fields. A nil pointer means leave the field
// alone, except that PushSet with nil Push explicitly clears push and metadata.
// A nil AllowRecord or AllowTuyaLocal may still be explicitly supplied (and
// should produce a warning for non-admins) through their Set flags.
type UserPatch struct {
	ID                                int64
	Name, Surname, Email              *string
	Password, Role                    *string
	AllowRecord, AllowTuyaLocal       *int64
	AllowRecordSet, AllowTuyaLocalSet bool
	LocalConnectionsAllowed           *bool
	MotionDetectionAllowed            *int64
	PushSet                           bool
	Push                              *string
	PushMetadata                      *UserPushMetadata
}

type UserPatchResult struct {
	Profile UserProfile
	Changed bool
	Ignored []string
	Err     error
}

// PatchUserProfiles applies patches in order. In atomic mode, a per-item
// failure rolls back the transaction, and no returned profile is persisted.
// In partial mode, successful items commit separately. A database failure
// other than an expected per-item error aborts the request in either mode.
func (s Store) PatchUserProfiles(ctx context.Context, p Principal, patches []UserPatch, partial bool, now time.Time) ([]UserPatchResult, error) {
	if p.UserID <= 0 {
		return nil, ErrForbidden
	}
	if len(patches) == 0 || len(patches) > MaxSessionBulk {
		return nil, errors.New("invalid number of user patches")
	}
	if s.DB == nil {
		return nil, ErrNoDB
	}
	out := make([]UserPatchResult, 0, len(patches))
	if partial {
		for _, patch := range patches {
			result, err := s.patchOneUser(ctx, p, patch, now)
			if err != nil {
				return out, err
			}
			out = append(out, result)
		}
		return out, nil
	}
	// Avoid opening a transaction for a first-item authorization failure.
	if !canPatchUser(p, patches[0].ID) {
		return append(out, UserPatchResult{Err: ErrForbidden}), nil
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	for _, patch := range patches {
		result, err := patchUserInTx(ctx, tx, p, patch, now)
		out = append(out, result)
		if err != nil || result.Err != nil {
			return out, err
		}
	}
	return out, tx.Commit()
}

func canPatchUser(p Principal, id int64) bool {
	return p.UserID > 0 && (p.Role == "admin" || p.UserID == id)
}

func (s Store) patchOneUser(ctx context.Context, p Principal, patch UserPatch, now time.Time) (UserPatchResult, error) {
	if !canPatchUser(p, patch.ID) {
		return UserPatchResult{Err: ErrForbidden}, nil
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return UserPatchResult{}, err
	}
	defer tx.Rollback()
	result, err := patchUserInTx(ctx, tx, p, patch, now)
	if err != nil || result.Err != nil {
		return result, err
	}
	return result, tx.Commit()
}

const lockPatchUser = `SELECT id, name, surname, email, role, allow_record, allow_tuya_local, ` +
	`local_connections_allowed, motion_detection_allowed, push, push_metadata, added_at, updated_at FROM users WHERE id = ? FOR UPDATE`

func patchUserInTx(ctx context.Context, tx *sql.Tx, p Principal, patch UserPatch, now time.Time) (result UserPatchResult, err error) {
	if !canPatchUser(p, patch.ID) {
		result.Err = ErrForbidden
		return result, nil
	}
	u := &result.Profile
	var allowRecord, allowTuyaLocal sql.NullInt64
	var pushMetadata []byte
	err = tx.QueryRowContext(ctx, lockPatchUser, patch.ID).Scan(&u.ID, &u.Name, &u.Surname, &u.Email, &u.Role,
		&allowRecord, &allowTuyaLocal, &u.LocalConnectionsAllowed, &u.MotionDetectionAllowed,
		&u.Push, &pushMetadata, &u.AddedAt, &u.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		result.Err = ErrUserNotFound
		return result, nil
	}
	if err != nil {
		return result, err
	}
	u.AllowRecord, u.AllowTuyaLocal = allowRecord.Int64, allowTuyaLocal.Int64
	if pushMetadata != nil {
		d := json.NewDecoder(bytes.NewReader(pushMetadata))
		d.DisallowUnknownFields()
		if err := d.Decode(&u.PushMetadata); err != nil {
			return result, errors.New("invalid user push metadata")
		}
		if u.PushMetadata != nil && u.PushMetadata.Telegram != nil {
			tg := u.PushMetadata.Telegram
			if tg.BotToken == "" || tg.TelegramID <= 0 {
				return result, errors.New("invalid Telegram push metadata")
			}
		}
	}
	if p.Role != "admin" {
		result.Ignored = ignoredUserPatchFields(patch)
		patch.Role, patch.AllowRecord, patch.AllowTuyaLocal = nil, nil, nil
		patch.LocalConnectionsAllowed, patch.MotionDetectionAllowed = nil, nil
	}

	oldEmail := u.Email
	var mutation userPatchMutation
	setUserPatchField(&mutation, "name", &u.Name, patch.Name, true)
	setUserPatchField(&mutation, "surname", &u.Surname, patch.Surname, true)
	setUserPatchField(&mutation, "email", &u.Email, patch.Email, true)
	setUserPatchField(&mutation, "role", &u.Role, patch.Role, true)
	// A nullable permission stored as NULL projects as zero. Writing an
	// explicit zero persists it but is not a visible change to the profile.
	setUserPatchField(&mutation, "allow_record", &u.AllowRecord, patch.AllowRecord, allowRecord.Valid)
	setUserPatchField(&mutation, "allow_tuya_local", &u.AllowTuyaLocal, patch.AllowTuyaLocal, allowTuyaLocal.Valid)
	setUserPatchField(&mutation, "local_connections_allowed", &u.LocalConnectionsAllowed, patch.LocalConnectionsAllowed, true)
	setUserPatchField(&mutation, "motion_detection_allowed", &u.MotionDetectionAllowed, patch.MotionDetectionAllowed, true)
	if patch.PushSet {
		if !reflect.DeepEqual(u.Push, patch.Push) {
			mutation.add("push", patch.Push, true)
			u.Push = patch.Push
		}
		if !reflect.DeepEqual(u.PushMetadata, patch.PushMetadata) {
			meta, err := json.Marshal(patch.PushMetadata)
			if err != nil {
				return result, err
			}
			mutation.add("push_metadata", string(meta), true)
			u.PushMetadata = patch.PushMetadata
		}
	}
	if patch.Password != nil {
		if !validCredentialLength(*patch.Password, 128) {
			return result, errors.New("invalid user patch password length")
		}
		if err := acquirePasswordWork(ctx); err != nil {
			return result, err
		}
		hash := hashRegistrationPassword(*patch.Password)
		<-passwordWork
		mutation.add("password", hash, true)
	}
	result.Changed = mutation.changed
	if result.Changed {
		u.UpdatedAt = now.Unix()
		mutation.add("updated_at", u.UpdatedAt, false)
	}
	if len(mutation.sets) == 0 {
		return result, nil
	}
	query := `UPDATE users SET ` + strings.Join(mutation.sets, ", ") + ` WHERE id = ?`
	if _, err := tx.ExecContext(ctx, query, append(mutation.args, patch.ID)...); err != nil {
		var dbErr *mysql.MySQLError
		if errors.As(err, &dbErr) && dbErr.Number == 1062 {
			result.Err = ErrEmailTaken
			return result, nil
		}
		return result, fmt.Errorf("update user profile: %w", err)
	}
	if oldEmail != u.Email {
		if err := guardDirectGrantEmail(ctx, tx, &oldEmail, u.Email); err != nil {
			if errors.Is(err, ErrEmailTaken) {
				return UserPatchResult{Err: ErrEmailTaken}, nil
			}
			return result, err
		}
	}
	return result, nil
}

func ignoredUserPatchFields(p UserPatch) []string {
	var ignored []string
	for _, field := range []struct {
		name    string
		present bool
	}{
		{"role", p.Role != nil},
		{"allow_record", p.AllowRecordSet || p.AllowRecord != nil},
		{"allow_tuya_local", p.AllowTuyaLocalSet || p.AllowTuyaLocal != nil},
		{"local_connections_allowed", p.LocalConnectionsAllowed != nil},
		{"motion_detection_allowed", p.MotionDetectionAllowed != nil},
	} {
		if field.present {
			ignored = append(ignored, field.name)
		}
	}
	return ignored
}

type userPatchMutation struct {
	sets    []string
	args    []any
	changed bool
}

func (m *userPatchMutation) add(column string, value any, changed bool) {
	m.sets = append(m.sets, column+" = ?")
	m.args = append(m.args, value)
	m.changed = m.changed || changed
}

func setUserPatchField[T comparable](m *userPatchMutation, column string, old, updated *T, nonNull bool) {
	if updated == nil {
		return
	}
	changed := *old != *updated
	if changed || !nonNull {
		m.add(column, *updated, changed)
		*old = *updated
	}
}
