package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/zerolink-m/zerohome-go/internal/listquery"
)

// ListUserProfiles returns a page and its filtered total, using an authenticated
// principal. Non-admins can only see their own profile, including in the count.
func (s Store) ListUserProfiles(ctx context.Context, p Principal, q listquery.Query) ([]UserProfile, int64, error) {
	if p.UserID <= 0 {
		return nil, 0, ErrForbidden
	}
	if q.Offset < 0 || q.Limit < 1 {
		return nil, 0, ErrInvalidPage
	}
	if q.Limit > listquery.MaxLimit {
		return nil, 0, ErrLimitTooLarge
	}
	where, order, args, err := buildUserListQuery(p, q)
	if err != nil {
		return nil, 0, err
	}
	if s.DB == nil {
		return nil, 0, ErrNoDB
	}

	// Use one consistent snapshot for the count and page.
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, 0, fmt.Errorf("begin user list: %w", err)
	}
	defer tx.Rollback()
	var total int64
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM users`+where, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count user profiles: %w", err)
	}
	out := make([]UserProfile, 0)
	if int64(q.Offset) < total {
		stmt := `SELECT ` + userProfileColumns + ` FROM users` + where + order + ` LIMIT ? OFFSET ?`
		out, err = readUserListPage(ctx, tx, stmt, append(args, q.Limit, q.Offset))
		if err != nil {
			return nil, 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, 0, fmt.Errorf("commit user list: %w", err)
	}
	return out, total, nil
}

func buildUserListQuery(p Principal, q listquery.Query) (where, order string, args []any, err error) {
	if q.HasFilter() {
		return "", "", nil, ErrInvalidFilter
	}
	terms := make([]string, 0, len(q.Sort)+1)
	hasID := false
	for _, term := range q.Sort {
		column, _ := userListColumn(term.Field)
		if column == "" {
			return "", "", nil, ErrInvalidSort
		}
		direction := " ASC"
		if term.Desc {
			direction = " DESC"
		}
		terms = append(terms, column+direction)
		hasID = hasID || column == "id"
	}
	// The Python endpoint leaves ties unspecified. Stabilize Go pagination
	// without changing the order of explicitly sorted keys.
	if !hasID {
		terms = append(terms, "id ASC")
	}
	order = " ORDER BY " + strings.Join(terms, ", ")

	conditions := make([]string, 0, len(q.Search)+1)
	if p.Role != "admin" {
		conditions = append(conditions, "id = ?")
		args = append(args, p.UserID)
	}
	for _, term := range q.Search {
		column, numeric := userListColumn(term.Field)
		if column == "" || term.Value == "" {
			return "", "", nil, ErrInvalidSearch
		}
		var condition string
		var value any = term.Value
		switch term.Method {
		case "equals", "exactly":
			if numeric {
				var ok bool
				value, ok = term.Integer()
				if !ok {
					return "", "", nil, ErrInvalidSearch
				}
			}
			condition = column + " = ?"
		case "include", "exclude", "starts", "ends":
			condition, value = sessionLike(column, numeric, term.Method, term.Value)
		default:
			return "", "", nil, ErrInvalidSearch
		}
		conditions = append(conditions, condition)
		args = append(args, value)
	}
	if len(conditions) != 0 {
		where = " WHERE " + strings.Join(conditions, " AND ")
	}
	return where, order, args, nil
}

func userListColumn(field string) (column string, numeric bool) {
	switch field {
	case "id", "added_at", "updated_at":
		return field, true
	case "name", "surname", "email", "role":
		return field, false
	default:
		return "", false
	}
}

func readUserListPage(ctx context.Context, tx *sql.Tx, stmt string, args []any) ([]UserProfile, error) {
	rows, err := tx.QueryContext(ctx, stmt, args...)
	if err != nil {
		return nil, fmt.Errorf("query user profiles: %w", err)
	}
	defer rows.Close()
	out := make([]UserProfile, 0)
	for rows.Next() {
		var u UserProfile
		var pushMetadata []byte
		if err := rows.Scan(&u.ID, &u.Name, &u.Surname, &u.Email, &u.Role, &u.AllowRecord, &u.AllowTuyaLocal,
			&u.LocalConnectionsAllowed, &u.MotionDetectionAllowed, &u.Push, &pushMetadata, &u.AddedAt, &u.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan user profile: %w", err)
		}
		if pushMetadata != nil {
			d := json.NewDecoder(bytes.NewReader(pushMetadata))
			d.DisallowUnknownFields()
			if err := d.Decode(&u.PushMetadata); err != nil {
				return nil, fmt.Errorf("invalid user push metadata")
			}
			if u.PushMetadata != nil && u.PushMetadata.Telegram != nil {
				tg := u.PushMetadata.Telegram
				if tg.BotToken == "" || tg.TelegramID <= 0 {
					return nil, fmt.Errorf("invalid Telegram push metadata")
				}
			}
		}
		out = append(out, u)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read user profiles: %w", err)
	}
	return out, nil
}
