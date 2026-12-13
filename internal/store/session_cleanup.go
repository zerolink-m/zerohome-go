package store

import (
	"context"
	"database/sql"
	"time"
)

const cleanupSettingSQL = "SELECT `key`, value FROM global_settings WHERE `key` = ? LOCK IN SHARE MODE"
const cleanupExpiredSQL = `DELETE FROM sessions WHERE last_seen <= ? ORDER BY last_seen, id LIMIT 500`

// CleanupExpiredSessions removes at most one batch per pass. Require explicit
// JSON booleans on every pass and hold both settings stable through the delete.
func (s Store) CleanupExpiredSessions(ctx context.Context, now time.Time) error {
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, setting := range []struct{ key, want string }{
		{"CLUSTER_ENABLED", "false"},
		{"SESSION_CLEANUP_ENABLED", "true"},
	} {
		var key, value string
		err := tx.QueryRowContext(ctx, cleanupSettingSQL, setting.key).Scan(&key, &value)
		if err == sql.ErrNoRows {
			return nil
		}
		if err != nil {
			return err
		}
		if key != setting.key || value != setting.want {
			return nil
		}
	}
	if _, err := tx.ExecContext(ctx, cleanupExpiredSQL, idleCutoff(now)); err != nil {
		return err
	}
	return tx.Commit()
}
