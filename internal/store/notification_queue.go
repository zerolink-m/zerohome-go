package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"unicode/utf8"
)

const (
	ErrInvalidNotificationClaim Error = "invalid notification queue claim or parameters"
	ErrNotificationQueueDB      Error = "notification queue database operation failed"
)

const notificationModeSQL = "SELECT `key`, value FROM global_settings WHERE `key` IN ('CLUSTER_ENABLED', 'NOTIFY_ENABLED')"

// StandaloneNotificationsEnabled requires both exact JSON booleans. Missing,
// duplicate, ambiguous or unreadable settings never authorize a sender.
func (s Store) StandaloneNotificationsEnabled(ctx context.Context) bool {
	if s.DB == nil {
		return false
	}
	rows, err := s.DB.QueryContext(ctx, notificationModeSQL)
	if err != nil {
		return false
	}
	defer rows.Close()
	var standalone, enabled bool
	for rows.Next() {
		var key, value string
		if rows.Scan(&key, &value) != nil {
			return false
		}
		switch {
		case key == "CLUSTER_ENABLED" && value == "false" && !standalone:
			standalone = true
		case key == "NOTIFY_ENABLED" && value == "true" && !enabled:
			enabled = true
		default:
			return false
		}
	}
	return rows.Err() == nil && standalone && enabled
}

// NotificationClaim is the write fence for one claim of an existing job. As in
// the pinned Python queue, Generation is the attempt count after claiming.
// This persistence API does not expose message, photo, or payload contents.
// The claim API does not enqueue, defer, or purge jobs. Do not mix it with a writer that
// refunds attempts (such as Python defer): reuse by the same node could make
// an old fence current again.
type NotificationClaim struct {
	ID         int64
	NodeID     string
	Generation int64
}

// motionNotificationPayload is the local-photo subset of Python's motion job.
// Recipients are a snapshot; delivery still needs to recheck access and settings.
type motionNotificationPayload struct {
	ObjectType string  `json:"object_type"`
	UserIDs    []int64 `json:"user_ids"`
}

const insertMotionNotification = `INSERT INTO notification_jobs
(kind, device_type, device_id, message, photo_key, payload, state, attempts,
 available_at, claimed_by, claimed_generation, created_at, updated_at)
VALUES ('motion', 'cams', ?, ?, ?, ?, 'pending', 0, ?, NULL, NULL, ?, ?)`

// The event writer owns the transaction and redacts any returned error.
func enqueueMotionNotification(ctx context.Context, tx *sql.Tx, cameraID, at int64, message, key string, payload motionNotificationPayload) (int64, error) {
	encoded, err := json.Marshal(payload)
	if err != nil {
		return 0, err
	}
	res, err := tx.ExecContext(ctx, insertMotionNotification, cameraID, message, key, string(encoded), at, at, at)
	if err != nil {
		return 0, err
	}
	return res.LastInsertId()
}

const selectDueNotificationJobs = `SELECT id, attempts FROM notification_jobs
WHERE state IN ('pending', 'sending') AND available_at <= ? AND attempts BETWEEN 0 AND 2147483646
ORDER BY available_at, id LIMIT ?`

const takeNotificationJob = `UPDATE notification_jobs
SET state = 'sending', claimed_by = ?, claimed_generation = ?, attempts = ?, available_at = ?, updated_at = ?
WHERE id = ? AND attempts = ? AND available_at <= ? AND state IN ('pending', 'sending')`

const lockNotificationClaim = `SELECT available_at FROM notification_jobs
WHERE id = ? AND state = 'sending' AND claimed_generation = ?
  AND CAST(claimed_by AS BINARY) = CAST(? AS BINARY) FOR UPDATE`

const stripNotificationPhoto = `CASE WHEN JSON_TYPE(payload) = 'OBJECT'
    THEN JSON_REMOVE(payload, '$.photo_jpeg_b64') ELSE payload END`

// ClaimNotificationJobs takes up to limit due jobs in (available_at, id) order.
// Expired sending jobs are eligible exactly at available_at. Contending claims
// may return fewer than limit; only successful CAS writes are returned, and
// only after the batch commits. Time arguments are caller-supplied Unix
// seconds/durations. Jobs at the maximum INT attempt count cannot be claimed.
func (s Store) ClaimNotificationJobs(ctx context.Context, nodeID string, now int64, limit int, leaseSeconds int64) ([]NotificationClaim, error) {
	if limit < 1 {
		return nil, nil
	}
	if !validNotificationNode(nodeID) || !validNotificationLease(now, leaseSeconds) {
		return nil, ErrInvalidNotificationClaim
	}
	if s.DB == nil {
		return nil, ErrNoDB
	}

	// Materialize just id/attempts before writing, as in the pinned query.
	// No locks span the candidate read; each update rechecks eligibility.
	rows, err := s.DB.QueryContext(ctx, selectDueNotificationJobs, now, limit)
	if err != nil {
		return nil, notificationQueueError(ctx, "select", err)
	}
	defer rows.Close()
	var candidates []NotificationClaim
	for rows.Next() {
		c := NotificationClaim{NodeID: nodeID}
		if err := rows.Scan(&c.ID, &c.Generation); err != nil {
			return nil, notificationQueueError(ctx, "scan", err)
		}
		c.Generation++
		candidates = append(candidates, c)
	}
	if err := rows.Err(); err != nil {
		return nil, notificationQueueError(ctx, "read", err)
	}
	if len(candidates) == 0 {
		return nil, nil
	}

	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, notificationQueueError(ctx, "claim", err)
	}
	defer tx.Rollback()
	var won []NotificationClaim
	for _, c := range candidates {
		res, err := tx.ExecContext(ctx, takeNotificationJob, nodeID, c.Generation, c.Generation,
			now+leaseSeconds, now, c.ID, c.Generation-1, now)
		if err != nil {
			return nil, notificationQueueError(ctx, "claim", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return nil, notificationQueueError(ctx, "claim count", err)
		}
		if n == 1 {
			won = append(won, c)
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, notificationQueueError(ctx, "commit claim", err)
	}
	return won, nil
}

// RenewNotificationClaim extends only the exact, still-live claim. Renew does
// not change the generation. A matched no-op renewal also succeeds.
func (s Store) RenewNotificationClaim(ctx context.Context, claim NotificationClaim, now, leaseSeconds int64) (bool, error) {
	if !validNotificationLease(now, leaseSeconds) {
		return false, ErrInvalidNotificationClaim
	}
	return s.mutateNotificationClaim(ctx, claim, "renew", func(tx *sql.Tx, availableAt int64) (bool, error) {
		if availableAt <= now {
			return false, nil
		}
		_, err := tx.ExecContext(ctx, `UPDATE notification_jobs SET available_at = ?, updated_at = ? WHERE id = ?`, now+leaseSeconds, now, claim.ID)
		return true, err
	})
}

// CompleteNotificationJob marks the job sent and strips the inline photo.
// As upstream, finish and failure may settle an expired but not yet replaced
// claim; a stale generation or a job no longer sending cannot be changed.
func (s Store) CompleteNotificationJob(ctx context.Context, claim NotificationClaim, now int64) (bool, error) {
	return s.mutateNotificationClaim(ctx, claim, "complete", func(tx *sql.Tx, _ int64) (bool, error) {
		_, err := tx.ExecContext(ctx, `UPDATE notification_jobs SET state = 'sent', updated_at = ?, payload = `+stripNotificationPhoto+` WHERE id = ?`, now, claim.ID)
		return true, err
	})
}

// FailNotificationJob schedules a retry below maxAttempts or marks the job
// failed otherwise. It merges delivered IDs into the persisted payload (not a
// caller snapshot), retaining the photo for retries only. It never delivers.
func (s Store) FailNotificationJob(ctx context.Context, claim NotificationClaim, now, maxAttempts int64, delivered []int64) (bool, error) {
	if maxAttempts < 1 {
		return false, ErrInvalidNotificationClaim
	}
	return s.mutateNotificationClaim(ctx, claim, "fail", func(tx *sql.Tx, availableAt int64) (bool, error) {
		state := "failed"
		if claim.Generation < maxAttempts {
			delay := notificationRetryDelay(claim.Generation)
			if now > math.MaxInt64-delay {
				return false, ErrInvalidNotificationClaim
			}
			state, availableAt = "pending", now+delay
		}

		const update = `UPDATE notification_jobs SET state = ?, available_at = ?, updated_at = ?`
		if len(delivered) == 0 {
			query := update
			if state == "failed" {
				query += `, payload = ` + stripNotificationPhoto
			}
			_, err := tx.ExecContext(ctx, query+` WHERE id = ?`, state, availableAt, now, claim.ID)
			return true, err
		}

		var payload []byte
		if err := tx.QueryRowContext(ctx, `SELECT payload FROM notification_jobs WHERE id = ?`, claim.ID).Scan(&payload); err != nil {
			return false, err
		}
		merged, err := mergeNotificationDelivered(payload, delivered)
		if err != nil {
			return false, err
		}
		if state == "failed" {
			delete(merged, "photo_jpeg_b64")
		}
		encoded, err := json.Marshal(merged)
		if err != nil {
			return false, err
		}
		_, err = tx.ExecContext(ctx, update+`, payload = ? WHERE id = ?`, state, availableAt, now, string(encoded), claim.ID)
		return true, err
	})
}

func notificationRetryDelay(attempt int64) int64 {
	switch {
	case attempt <= 1:
		return 15
	case attempt >= 6:
		return 300
	default:
		return 15 << (attempt - 1)
	}
}

func mergeNotificationDelivered(payload []byte, delivered []int64) (map[string]json.RawMessage, error) {
	object := make(map[string]json.RawMessage)
	if len(payload) > 0 && payload[0] == '{' {
		if err := json.Unmarshal(payload, &object); err != nil {
			return nil, err
		}
	}
	var existing []json.RawMessage
	if raw := object["delivered"]; len(raw) > 0 && raw[0] == '[' {
		if err := json.Unmarshal(raw, &existing); err != nil {
			return nil, err
		}
	}
	ids := make([]json.RawMessage, 0, len(existing)+len(delivered))
	seen := make(map[string]bool)
	add := func(id string) {
		if id == "-0" {
			id = "0"
		}
		if !seen[id] {
			ids = append(ids, json.RawMessage(id))
			seen[id] = true
		}
	}
	for _, raw := range existing {
		// The array already decoded as JSON, so a leading optional minus
		// followed only by digits identifies integers, not bools or floats.
		start := 0
		if raw[0] == '-' {
			start = 1
		}
		i := start
		for i < len(raw) && raw[i] >= '0' && raw[i] <= '9' {
			i++
		}
		if i > start && i == len(raw) {
			add(string(raw))
		}
	}
	for _, id := range delivered {
		add(strconv.FormatInt(id, 10))
	}
	var err error
	object["delivered"], err = json.Marshal(ids)
	return object, err
}

func validNotificationNode(nodeID string) bool {
	return nodeID != "" && utf8.ValidString(nodeID) && utf8.RuneCountInString(nodeID) <= 64
}

func validNotificationLease(now, leaseSeconds int64) bool {
	return leaseSeconds > 0 && now <= math.MaxInt64-leaseSeconds
}

// Compare and mutate under one record lock. Bytewise owner equality prevents
// a default MySQL collation from treating distinct node IDs as the same owner.
func (s Store) mutateNotificationClaim(ctx context.Context, claim NotificationClaim, op string, mutate func(*sql.Tx, int64) (bool, error)) (bool, error) {
	if claim.ID < 1 || claim.Generation < 1 || claim.Generation > math.MaxInt32 || !validNotificationNode(claim.NodeID) {
		return false, ErrInvalidNotificationClaim
	}
	if s.DB == nil {
		return false, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, notificationQueueError(ctx, op, err)
	}
	defer tx.Rollback()
	var availableAt int64
	err = tx.QueryRowContext(ctx, lockNotificationClaim, claim.ID, claim.Generation, claim.NodeID).Scan(&availableAt)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, notificationQueueError(ctx, op, err)
	}
	ok, err := mutate(tx, availableAt)
	if err != nil || !ok {
		return false, notificationQueueError(ctx, op, err)
	}
	if err := tx.Commit(); err != nil {
		return false, notificationQueueError(ctx, op, err)
	}
	return true, nil
}

// Driver and scan errors can contain stored values or connection details.
// Deliberately do not wrap those errors with their original text or cause.
func notificationQueueError(ctx context.Context, op string, err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrInvalidNotificationClaim):
		return ErrInvalidNotificationClaim
	case ctx.Err() != nil:
		return ctx.Err()
	default:
		return fmt.Errorf("%s: %w", op, ErrNotificationQueueDB)
	}
}
