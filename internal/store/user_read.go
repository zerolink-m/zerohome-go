package store

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

// UserProfile is the legacy UserOut projection, separate from login records.
type UserProfile struct {
	ID                      int64             `json:"id"`
	Name                    string            `json:"name"`
	Surname                 string            `json:"surname"`
	Email                   string            `json:"email"`
	Role                    string            `json:"role"`
	AllowRecord             int64             `json:"allow_record"`
	AllowTuyaLocal          int64             `json:"allow_tuya_local"`
	LocalConnectionsAllowed bool              `json:"local_connections_allowed"`
	MotionDetectionAllowed  int64             `json:"motion_detection_allowed"`
	Push                    *string           `json:"push"`
	PushMetadata            *UserPushMetadata `json:"push_metadata"`
	AddedAt                 int64             `json:"added_at"`
	UpdatedAt               int64             `json:"updated_at"`
}

type UserPushMetadata struct {
	Telegram *UserTelegramPush `json:"telegram"`
}

type UserTelegramPush struct {
	BotToken   string `json:"bot_token"`
	TelegramID int64  `json:"telegram_id"`
}

const userProfileColumns = `id, name, surname, email, role, COALESCE(allow_record, 0), COALESCE(allow_tuya_local, 0), ` +
	`local_connections_allowed, motion_detection_allowed, push, push_metadata, added_at, updated_at`

// GetUserProfiles returns matches in request order, omitting missing IDs. Pass
// only an authenticated principal and a nonempty list of distinct IDs.
func (s Store) GetUserProfiles(ctx context.Context, p Principal, ids []int64) ([]UserProfile, error) {
	// The legacy users and sessions bulk reads share a 100-ID limit.
	if len(ids) == 0 || len(ids) > MaxSessionBulk {
		return nil, fmt.Errorf("invalid number of user profile IDs")
	}
	for _, id := range ids {
		if p.UserID <= 0 || (p.UserID != id && p.Role != "admin") {
			return nil, ErrForbidden
		}
	}
	if s.DB == nil {
		return nil, ErrNoDB
	}
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	stmt := `SELECT ` + userProfileColumns + ` FROM users WHERE id IN (` + strings.Repeat("?, ", len(ids)-1) + `?)`
	rows, err := s.DB.QueryContext(ctx, stmt, args...)
	if err != nil {
		return nil, fmt.Errorf("query user profiles: %w", err)
	}
	defer rows.Close()
	byID := make(map[int64]UserProfile, len(ids))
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
		byID[u.ID] = u
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read user profiles: %w", err)
	}
	out := make([]UserProfile, 0, len(byID))
	for _, id := range ids {
		if u, ok := byID[id]; ok {
			out = append(out, u)
		}
	}
	return out, nil
}
