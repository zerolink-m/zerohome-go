package store

import (
	"context"
	"database/sql"
	"strconv"
	"time"
)

const cleanupSettingSQL = "SELECT `key`, value FROM global_settings WHERE `key` = ? LOCK IN SHARE MODE"
const cleanupExpiredSQL = `DELETE FROM sessions WHERE last_seen <= ? ORDER BY last_seen, id LIMIT 500`

// CleanupExpiredSessions removes at most one batch per pass. Require explicit
// JSON booleans on every pass and hold both settings stable through the delete.
func (s Store) CleanupExpiredSessions(ctx context.Context, now time.Time) error {
	return s.cleanupStandalone(ctx, "SESSION_CLEANUP_ENABLED", func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, cleanupExpiredSQL, idleCutoff(now))
		return err
	})
}

// Claims survive settlement, and available_at can still be a lease deadline.
// Only the exact terminal state and its last update determine eligibility.
const cleanupNotificationsSQL = `DELETE FROM notification_jobs
WHERE state IN ('sent', 'failed') AND CAST(state AS BINARY) IN ('sent', 'failed')
AND updated_at > 0 AND updated_at < ? ORDER BY updated_at, id LIMIT 500`

// CleanupNotificationJobs never follows photo keys or modifies motion events.
func (s Store) CleanupNotificationJobs(ctx context.Context, now time.Time) error {
	return s.cleanupStandalone(ctx, "NOTIFY_ENABLED", func(tx *sql.Tx) error {
		raw, err := lockedCleanupSetting(ctx, tx, "NOTIFY_JOB_RETENTION_DAYS")
		if err != nil {
			return err
		}
		days, err := strconv.ParseInt(raw, 10, 64)
		// Require a canonical positive JSON integer. Bound before multiplying.
		if err != nil || days <= 0 || strconv.FormatInt(days, 10) != raw || days > now.Unix()/86400 {
			return nil
		}
		_, err = tx.ExecContext(ctx, cleanupNotificationsSQL, now.Unix()-days*86400)
		return err
	})
}

func lockedCleanupSetting(ctx context.Context, tx *sql.Tx, name string) (string, error) {
	var key, value string
	err := tx.QueryRowContext(ctx, cleanupSettingSQL, name).Scan(&key, &value)
	if err == sql.ErrNoRows || (err == nil && key != name) {
		return "", nil
	}
	return value, err
}

// Lock standalone ownership and the worker policy through each bounded pass.
func (s Store) cleanupStandalone(ctx context.Context, enabled string, pass func(*sql.Tx) error) error {
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, setting := range []struct{ key, want string }{
		{"CLUSTER_ENABLED", "false"},
		{enabled, "true"},
	} {
		value, err := lockedCleanupSetting(ctx, tx, setting.key)
		if err != nil || value != setting.want {
			return err
		}
	}
	if err := pass(tx); err != nil {
		return err
	}
	return tx.Commit()
}
