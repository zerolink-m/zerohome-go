package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"time"
)

const (
	ErrInvalidGlobalSettingValue Error = "invalid global setting value"
	ErrGlobalSettingNotWritable  Error = "global setting is not writable"
	errGlobalSettingWrite        Error = "global setting write failed"
)

const (
	lockGlobalRevisionSQL = globalRevisionSQL + " FOR UPDATE"
	lockGlobalKeysSQL     = "SELECT `key` FROM global_settings FOR UPDATE"
	lockNodeKeysSQL       = "SELECT node_id, `key` FROM node_settings FOR UPDATE"
	insertRevisionSQL     = "INSERT INTO system_settings (id, revision, updated_at) VALUES (1, 0, ?)"
	updateRevisionSQL     = "UPDATE system_settings SET revision = ?, updated_at = ? WHERE id = 1"
	insertGlobalSQL       = "INSERT INTO global_settings (`key`, value) VALUES (?, ?)"
	updateGlobalSQL       = "UPDATE global_settings SET value = ? WHERE CAST(`key` AS BINARY) = CAST(? AS BINARY)"
)

// PatchGlobalSetting persists one independently validated runtime setting and
// advances the shared revision, including when the value has not changed.
func (s Store) PatchGlobalSetting(ctx context.Context, p Principal, key string, raw json.RawMessage, now time.Time) (GlobalSetting, int64, error) {
	if p.UserID <= 0 || p.Role != "admin" {
		return GlobalSetting{}, 0, ErrForbidden
	}
	setting, err := validateGlobalSettingPatch(key, raw)
	if err != nil {
		return GlobalSetting{}, 0, err
	}
	if s.DB == nil {
		return GlobalSetting{}, 0, ErrNoDB
	}
	value, err := json.Marshal(setting.value)
	if err != nil {
		return GlobalSetting{}, 0, errGlobalSettingWrite
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return GlobalSetting{}, 0, errGlobalSettingWrite
	}
	defer tx.Rollback()

	// Follow Python's lock ordering so both backends serialize under the same
	// singleton. Since the supported settings are independent, do not read
	// other values (in particular, secret material) while locking the rows.
	var revision int64
	err = tx.QueryRowContext(ctx, lockGlobalRevisionSQL).Scan(&revision)
	if errors.Is(err, sql.ErrNoRows) {
		_, err = tx.ExecContext(ctx, insertRevisionSQL, now.Unix())
	}
	if err != nil || revision < 0 || revision == math.MaxInt64 {
		return GlobalSetting{}, 0, errGlobalSettingWrite
	}
	exists, err := lockGlobalSettingKeys(ctx, tx, key)
	if err != nil {
		return GlobalSetting{}, 0, errGlobalSettingWrite
	}
	rows, err := tx.QueryContext(ctx, lockNodeKeysSQL)
	if err != nil {
		return GlobalSetting{}, 0, errGlobalSettingWrite
	}
	for rows.Next() {
		// Acquire the row locks without inspecting settings for any node.
	}
	if rows.Err() != nil {
		return GlobalSetting{}, 0, errGlobalSettingWrite
	}
	if exists {
		_, err = tx.ExecContext(ctx, updateGlobalSQL, string(value), key)
	} else {
		_, err = tx.ExecContext(ctx, insertGlobalSQL, key, string(value))
	}
	if err != nil {
		return GlobalSetting{}, 0, errGlobalSettingWrite
	}
	revision++
	res, err := tx.ExecContext(ctx, updateRevisionSQL, revision, now.Unix())
	if err != nil {
		return GlobalSetting{}, 0, errGlobalSettingWrite
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return GlobalSetting{}, 0, errGlobalSettingWrite
	}
	if err := tx.Commit(); err != nil {
		return GlobalSetting{}, 0, errGlobalSettingWrite
	}
	return setting, revision, nil
}

func lockGlobalSettingKeys(ctx context.Context, tx *sql.Tx, target string) (bool, error) {
	rows, err := tx.QueryContext(ctx, lockGlobalKeysSQL)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	var found bool
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return false, err
		}
		found = found || key == target
	}
	return found, rows.Err()
}

func validateGlobalSettingPatch(key string, raw json.RawMessage) (GlobalSetting, error) {
	kind, known := globalSettingKinds[key]
	if !known {
		return GlobalSetting{}, ErrGlobalSettingNotFound
	}
	// Explicit write allowlist, based on the independent Settings constraints
	// in Python app/core/config.py. The read registry alone is not sufficient:
	// cluster, storage, worker integrations and credentials remain read-only
	// until their coupled constraints are implemented. Require canonical JSON
	// scalar types rather than Python's permissive input coercions.
	switch key {
	case "MOTION_DETECTION_ENABLED", "MOTION_DEBUG_LOG":
		if kind != settingBool {
			return GlobalSetting{}, ErrGlobalSettingNotWritable
		}
	case "MOTION_COOLDOWN_SECONDS", "NOTIFY_JOB_RETENTION_DAYS":
		if kind != settingInt {
			return GlobalSetting{}, ErrGlobalSettingNotWritable
		}
	default:
		return GlobalSetting{}, ErrGlobalSettingNotWritable
	}
	setting, err := ProjectGlobalSetting(key, raw)
	if err != nil {
		return GlobalSetting{}, ErrInvalidGlobalSettingValue
	}
	if v, ok := setting.value.(int64); ok && v < 0 {
		return GlobalSetting{}, ErrInvalidGlobalSettingValue
	}
	return setting, nil
}
