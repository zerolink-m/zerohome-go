package store

import (
	"context"
	"fmt"
	"time"
)

const deviceActivityTimeout = 2 * time.Second

// RecordCameraUsed records an already authorized, successful camera control
// action. Pass the authenticated session principal (including for invitees),
// or nil for an authorized share; the share issuer is not the actor.
// This is best-effort telemetry: report errors separately from the action's
// result. It neither authorizes nor performs the action.
func (s Store) RecordCameraUsed(ctx context.Context, id int64, session *Principal, happenedAt time.Time) error {
	return s.recordDeviceActivity(ctx, "cams", "last_used", id, session, happenedAt)
}

// RecordSwitchUsed records an already authorized, successful switch action.
// It follows the actor and best-effort rules of RecordCameraUsed and does not
// change switch state.
func (s Store) RecordSwitchUsed(ctx context.Context, id int64, session *Principal, happenedAt time.Time) error {
	return s.recordDeviceActivity(ctx, "switches", "last_used", id, session, happenedAt)
}

// RecordCameraWatched records successful live viewing, not a playlist request
// or archive access. It follows the actor and best-effort rules of
// RecordCameraUsed; callers are responsible for deciding when to record a view
// (including HLS episode coalescing).
func (s Store) RecordCameraWatched(ctx context.Context, id int64, session *Principal, happenedAt time.Time) error {
	return s.recordDeviceActivity(ctx, "cams", "last_watched", id, session, happenedAt)
}

func (s Store) recordDeviceActivity(ctx context.Context, table, field string, id int64, session *Principal, happenedAt time.Time) error {
	if s.DB == nil {
		return ErrNoDB
	}
	var userID any
	if session != nil {
		userID = session.UserID
	}
	ts := happenedAt.Unix()
	ctx, cancel := context.WithTimeout(ctx, deviceActivityTimeout)
	defer cancel()

	// Only the fixed table/field pairs above reach this query. Resolve the
	// actor in the same statement so deleted actors, like share viewers, are
	// recorded as NULL. Update the pair atomically, allowing replacements in
	// the same second as Python does. Stale events and missing rows are no-ops.
	query := `UPDATE ` + table + ` SET ` + field + ` = ?, ` + field + `_by = (SELECT id FROM users WHERE id = ?)
		WHERE id = ? AND (` + field + ` IS NULL OR ` + field + ` <= ?)`
	if _, err := s.DB.ExecContext(ctx, query, ts, userID, id, ts); err != nil {
		return fmt.Errorf("record %s for %s %d: %w", field, table, id, err)
	}
	return nil
}
