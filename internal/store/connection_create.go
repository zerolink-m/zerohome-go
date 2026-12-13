package store

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	ErrInvalidConnection        Error = "invalid connection metadata"
	ErrConnectionKeyUnavailable Error = "connection credential key unavailable"
	connectionKeyEnv                  = "ZEROHOME_CONNECTION_KEY_HEX"
)

// DisabledConnection cannot request activation or choose an owner. Snapshot
// both JSON documents at validation so caller mutations can't bypass redaction.
type DisabledConnection struct {
	provider, name      string
	public, credentials []byte
}

func NewDisabledConnection(provider, name string, meta map[string]any) (DisabledConnection, error) {
	var input DisabledConnection
	if name == "" || !utf8.ValidString(name) || utf8.RuneCountInString(name) > MaxConnectionNameLength {
		return input, ErrInvalidConnection
	}
	public := make(map[string]any)
	switch provider {
	case "tuya_cloud":
		for _, key := range []string{"access_id", "access_secret", "endpoint"} {
			if v, ok := meta[key].(string); !ok || v == "" || !utf8.ValidString(v) {
				return input, ErrInvalidConnection
			}
		}
		switch meta["endpoint"] {
		case "cn", "us", "us-e", "eu", "eu-w", "in", "sg",
			"openapi.tuyacn.com", "openapi.tuyaus.com", "openapi-ueaz.tuyaus.com", "openapi.tuyaeu.com",
			"openapi-weaz.tuyaeu.com", "openapi.tuyain.com", "openapi-sg.iotbing.com":
		default:
			return input, ErrInvalidConnection
		}
		public["access_id"], public["endpoint"] = meta["access_id"], meta["endpoint"]
		if uid, ok := meta["tuya_uid"]; ok {
			// This identifier is public. Do not accept nested credential bags.
			switch uid.(type) {
			case nil, string, json.Number, bool, float64, int, int64:
				public["tuya_uid"] = uid
			default:
				return input, ErrInvalidConnection
			}
		}
	case "ufanet-smart-home":
		for _, key := range []string{"contract", "password"} {
			if v, ok := meta[key].(string); !ok || strings.TrimSpace(v) == "" || !utf8.ValidString(v) {
				return input, ErrInvalidConnection
			}
		}
		public["contract"] = meta["contract"]
	default:
		return input, ErrInvalidConnection
	}
	if len(meta) != len(public)+1 {
		return input, ErrInvalidConnection
	}
	identifiers, err := json.Marshal(public)
	if err != nil {
		return input, ErrInvalidConnection
	}
	credentials, err := json.Marshal(meta)
	if err != nil {
		return input, ErrInvalidConnection
	}
	return DisabledConnection{provider, name, identifiers, credentials}, nil
}

// Matches checks the create projection even when an admin made the request.
func (input DisabledConnection) Matches(p Principal, row ConnectionMetadata) bool {
	return row.ID > 0 && row.UID == p.UserID && row.Provider == input.provider && row.Name == input.name &&
		row.Enabled == 0 && row.Status == "unknown" && row.LastCheckedAt == nil && row.LastSyncedAt == nil && row.LastSyncError == nil
}

const insertDisabledConnection = `INSERT INTO connections
	(uid, provider, name, meta, enabled, status, last_checked_at, last_synced_at, last_sync_error, added_at, updated_at, sync_revision)
	VALUES (?, ?, ?, ?, 0, 'unknown', NULL, NULL, NULL, ?, ?, 0)`
const insertConnectionCredentials = `INSERT INTO connection_credentials (connection_id, credentials, updated_at) VALUES (?, ?, ?)`

// Both providers use a versioned encrypted credentials record, never the
// legacy plaintext format. A future sync reader must explicitly support it.
func (s Store) CreateDisabledConnection(ctx context.Context, p Principal, input DisabledConnection, now time.Time) (ConnectionMetadata, error) {
	var empty ConnectionMetadata
	if p.UserID <= 0 || p.Role != "user" && p.Role != "admin" {
		return empty, ErrForbidden
	}
	if len(input.credentials) == 0 {
		return empty, ErrInvalidConnection
	}
	key, err := hex.DecodeString(os.Getenv(connectionKeyEnv))
	if err != nil || len(key) != 32 {
		return empty, ErrConnectionKeyUnavailable
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return empty, ErrConnectionKeyUnavailable
	}
	box, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return empty, ErrConnectionKeyUnavailable
	}
	if s.DB == nil {
		return empty, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return empty, err
	}
	defer tx.Rollback()
	// No account/name uniqueness constraint: identical creates get distinct IDs.
	res, err := tx.ExecContext(ctx, insertDisabledConnection, p.UserID, input.provider, input.name, string(input.public), now.Unix(), now.Unix())
	if err != nil {
		return empty, err
	}
	id, err := res.LastInsertId()
	if err != nil || id <= 0 {
		return empty, Error("missing connection insert id")
	}
	aad := fmt.Sprintf("connection:v1:%d:%d:%s", p.UserID, id, input.provider)
	sealed, err := json.Marshal(map[string][]byte{"aes256gcm_v1": box.Seal(nil, nil, input.credentials, []byte(aad))})
	if err != nil {
		return empty, err
	}
	if _, err := tx.ExecContext(ctx, insertConnectionCredentials, id, string(sealed), now.Unix()); err != nil {
		return empty, err
	}
	rows, err := getConnections(ctx, tx, p, []int64{id})
	if err != nil {
		return empty, err
	}
	row := rows[0]
	if !input.Matches(p, row) {
		return empty, Error("invalid disabled connection projection")
	}
	if err := tx.Commit(); err != nil {
		return empty, err
	}
	return row, nil
}
