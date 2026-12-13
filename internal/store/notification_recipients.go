package store

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/motionstore"
)

const (
	ErrNotificationClaimUnavailable Error = "notification claim is not live"
	ErrNotificationLoadDB           Error = "notification delivery database read failed"
	ErrNotificationPhotoPending     Error = "notification photo is still uploading"
)

// NotificationDeliveryJob is a private projection for a trusted worker, never
// an HTTP response or a log record. It contains no push credentials or user profiles.
type NotificationDeliveryJob struct {
	Kind         string  `json:"-"`
	DeviceType   string  `json:"-"`
	DeviceID     int64   `json:"-"`
	Text         string  `json:"-"`
	PhotoKey     string  `json:"-"`
	Photo        []byte  `json:"-"`
	RecipientIDs []int64 `json:"-"`
	DeliveredIDs []int64 `json:"-"`
}

const selectNotificationDelivery = `SELECT kind, device_type, device_id, photo_key,
JSON_EXTRACT(payload, '$.delivered'), JSON_EXTRACT(payload, '$.user_ids'),
JSON_EXTRACT(payload, '$.object_type'), JSON_EXTRACT(payload, '$.filter')
FROM notification_jobs WHERE id = ? AND CAST(state AS BINARY) = 'sending' AND claimed_generation = ?
AND CAST(claimed_by AS BINARY) = CAST(? AS BINARY) AND available_at > UNIX_TIMESTAMP()`

// Only retrieve message and bounded photo data after confirming a live claim
// and finding eligible recipients in the same snapshot.
const selectNotificationContents = `SELECT message, CASE WHEN ? AND
OCTET_LENGTH(JSON_EXTRACT(payload, '$.photo_jpeg_b64')) <= ?
THEN JSON_EXTRACT(payload, '$.photo_jpeg_b64') END FROM notification_jobs WHERE id = ?`

const maxNotificationInlinePhoto = 16 << 20

const selectNotificationMotionEvent = `SELECT object_type, confidence, object_size, photo_state, detected_at
FROM motion_events WHERE cam_id = ? AND photo_key = ? AND CAST(photo_key AS BINARY) = CAST(? AS BINARY)
ORDER BY id DESC LIMIT 1`

// LoadNotificationJob returns current candidate IDs and message data for a
// live, exact queue claim. The worker must not use this snapshot to authorize
// delivery: recheck with CheckNotificationRecipient before each send. No
// storage backend is opened. A validated photo key is only a locator, not a
// guarantee that any object is present.
func (s Store) LoadNotificationJob(ctx context.Context, claim NotificationClaim) (NotificationDeliveryJob, error) {
	return s.readNotificationDelivery(ctx, claim, 0, nil)
}

// CheckNotificationRecipient rechecks in a fresh read-only snapshot, so changes
// during an earlier send are visible. A stale claim is an error; revoked or
// ineligible recipients are skips. No user or notification contents are returned.
// This does not revalidate a loaded attachment; a future sink must check that
// the associated event still exists before using the attachment.
func (s Store) CheckNotificationRecipient(ctx context.Context, claim NotificationClaim, userID int64) (bool, error) {
	if userID <= 0 {
		return false, nil
	}
	job, err := s.readNotificationDelivery(ctx, claim, userID, nil)
	return len(job.RecipientIDs) != 0, err
}

// NotificationTelegramTarget is ephemeral and must never be logged or persisted.
// A nonempty PhotoKey authorizes only the matching, still-present motion event.
type NotificationTelegramTarget struct {
	BotToken   string `json:"-"`
	ChatID     int64  `json:"-"`
	Kind       string `json:"-"`
	DeviceType string `json:"-"`
	DeviceID   int64  `json:"-"`
	PhotoKey   string `json:"-"`
}

// ResolveNotificationTelegram rechecks eligibility, event existence and channel
// in one fresh snapshot. A zero target means skip. No transaction spans HTTP.
func (s Store) ResolveNotificationTelegram(ctx context.Context, claim NotificationClaim, userID int64) (NotificationTelegramTarget, error) {
	var target NotificationTelegramTarget
	if userID <= 0 {
		return target, nil
	}
	job, err := s.readNotificationDelivery(ctx, claim, userID, &target)
	if err != nil || target.BotToken == "" || target.ChatID <= 0 {
		return NotificationTelegramTarget{}, err
	}
	target.Kind, target.DeviceType, target.DeviceID = job.Kind, job.DeviceType, job.DeviceID
	return target, nil
}

func (s Store) readNotificationDelivery(ctx context.Context, claim NotificationClaim, userID int64, target *NotificationTelegramTarget) (NotificationDeliveryJob, error) {
	var zero NotificationDeliveryJob
	if claim.ID < 1 || claim.Generation < 1 || claim.Generation > math.MaxInt32 || !validNotificationNode(claim.NodeID) {
		return zero, ErrInvalidNotificationClaim
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if s.DB == nil {
		return zero, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return zero, notificationLoadError(ctx)
	}
	defer tx.Rollback()
	var out NotificationDeliveryJob
	var deviceType, key sql.NullString
	var deviceID sql.NullInt64
	var deliveredRaw, usersRaw, objectRaw, filterRaw []byte
	err = tx.QueryRowContext(ctx, selectNotificationDelivery, claim.ID, claim.Generation, claim.NodeID).
		Scan(&out.Kind, &deviceType, &deviceID, &key, &deliveredRaw, &usersRaw, &objectRaw, &filterRaw)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) && ctx.Err() == nil {
			return zero, ErrNotificationClaimUnavailable
		}
		return zero, notificationLoadError(ctx)
	}
	out.DeviceType, out.DeviceID = deviceType.String, deviceID.Int64
	out.DeliveredIDs = notificationUserIDs(deliveredRaw)
	motion := out.Kind == "motion"
	var event *notificationMotionEvent
	var motionIDs []int64
	var object string
	// The device table comes exclusively from this allowlist.
	if out.DeviceID > 0 && (out.DeviceType == "cams" || !motion && out.DeviceType == "switches") {
		if motion {
			motionIDs = notificationUserIDs(usersRaw)
			if len(motionIDs) != 0 && (userID == 0 || slices.Contains(motionIDs, userID)) {
				_ = json.Unmarshal(objectRaw, &object)
				if validNotificationPhotoKey(out.DeviceID, key.String) {
					event, err = readNotificationMotionEvent(ctx, tx, out.DeviceID, key.String)
					if err != nil {
						return zero, notificationLoadError(ctx)
					}
					if event != nil {
						object = event.object
					}
				}
				out.RecipientIDs, err = readNotificationRecipients(ctx, tx, out, userID, motionIDs, object, "", event)
			}
		} else if filter, ok := notificationFilter(filterRaw); ok {
			out.RecipientIDs, err = readNotificationRecipients(ctx, tx, out, userID, nil, "", filter, nil)
		}
		if err != nil {
			return zero, notificationLoadError(ctx)
		}
	}
	if target != nil && len(out.RecipientIDs) != 0 {
		var token, chat []byte
		err := tx.QueryRowContext(ctx, `SELECT JSON_EXTRACT(push_metadata, '$.telegram.bot_token'),
			JSON_EXTRACT(push_metadata, '$.telegram.telegram_id') FROM users
			WHERE id = ? AND CAST(push AS BINARY) = 'telegram'`, userID).Scan(&token, &chat)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return zero, notificationLoadError(ctx)
		}
		if err == nil {
			if json.Unmarshal(token, &target.BotToken) != nil || json.Unmarshal(chat, &target.ChatID) != nil {
				*target = NotificationTelegramTarget{}
			} else if event != nil {
				target.PhotoKey = key.String
			}
		}
	}
	var photoRaw []byte
	if userID == 0 && len(out.RecipientIDs) != 0 {
		if err := tx.QueryRowContext(ctx, selectNotificationContents, event != nil,
			base64.StdEncoding.EncodedLen(maxNotificationInlinePhoto)+2, claim.ID).Scan(&out.Text, &photoRaw); err != nil {
			return zero, notificationLoadError(ctx)
		}
	}
	if err := tx.Commit(); err != nil {
		return zero, notificationLoadError(ctx)
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if userID == 0 && len(out.RecipientIDs) != 0 && event != nil {
		out.Photo = notificationInlinePhoto(photoRaw)
		switch {
		case len(out.Photo) != 0, !event.state.Valid, event.state.String == "ready":
			out.PhotoKey = key.String
		case event.state.String == "uploading" && event.detectedAt > time.Now().Unix()-60:
			// The current worker has no defer operation. Do not silently drop
			// a photo that is still uploading; let the worker retry normally.
			return zero, ErrNotificationPhotoPending
		}
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return out, nil
}

type notificationMotionEvent struct {
	object                 string
	confidence, objectSize float32
	state                  sql.NullString
	detectedAt             int64
}

func readNotificationMotionEvent(ctx context.Context, tx *sql.Tx, cameraID int64, key string) (*notificationMotionEvent, error) {
	var e notificationMotionEvent
	err := tx.QueryRowContext(ctx, selectNotificationMotionEvent, cameraID, key, key).
		Scan(&e.object, &e.confidence, &e.objectSize, &e.state, &e.detectedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return &e, err
}

// Prefer the current preferences and visibility over the queued ID snapshot.
// A direct accepted invitation is tied to the user's current email, not to
// recipient_id or to a connection grant. As upstream, delivery does not use
// device enabled/disabled as a visibility grant (e.g. an offline alert).
func readNotificationRecipients(ctx context.Context, tx *sql.Tx, job NotificationDeliveryJob, userID int64, motionIDs []int64,
	object, filter string, event *notificationMotionEvent) ([]int64, error) {
	noPreferences := `NOT EXISTS (SELECT 1 FROM push_settings AS configured WHERE configured.device_type = ? AND configured.device_id = d.id)`
	query := `SELECT u.id FROM ` + job.DeviceType + ` AS d
JOIN users AS u ON u.id > 0
LEFT JOIN push_settings AS p ON p.user_id = u.id AND p.device_type = ? AND p.device_id = d.id
WHERE d.id = ? AND (u.id = d.owner OR EXISTS (
    SELECT 1 FROM invitations AS i WHERE i.device_type = ? AND i.device_id = d.id
      AND CAST(i.status AS BINARY) = 'accepted' AND CAST(LOWER(i.email) AS BINARY) = CAST(LOWER(u.email) AS BINARY)
  ) OR (u.role = 'admin' AND p.enabled = 1))`
	args := []any{job.DeviceType, job.DeviceID, job.DeviceType}
	if job.Kind == "motion" {
		query += ` AND p.enabled = 1 AND p.motion_detection_enabled = 1`
		switch object {
		case "person", "dog", "cat", "car":
			query += ` AND p.motion_detect_` + object + ` = 1`
		}
		if event != nil {
			query += ` AND p.motion_min_confidence <= CAST(? AS FLOAT) AND p.motion_min_object_size <= CAST(? AS FLOAT)`
			args = append(args, event.confidence, event.objectSize)
		}
	} else if filter != "" {
		query += ` AND p.enabled = 1 AND p.` + filter + ` = 1`
	} else {
		query += ` AND (p.enabled = 1 OR ` + noPreferences + `)`
		args = append(args, job.DeviceType)
	}
	if userID > 0 {
		query += ` AND u.id = ?`
		args = append(args, userID)
	}
	rows, err := tx.QueryContext(ctx, query+` ORDER BY u.id`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		if _, prior := slices.BinarySearch(job.DeliveredIDs, id); prior {
			continue
		}
		if job.Kind == "motion" {
			if _, queued := slices.BinarySearch(motionIDs, id); !queued {
				continue
			}
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func notificationUserIDs(raw json.RawMessage) []int64 {
	var entries []json.RawMessage
	if json.Unmarshal(raw, &entries) != nil {
		return nil
	}
	var ids []int64
	for _, entry := range entries {
		// Reject booleans, strings, fractions, and IDs outside the actual
		// users.id (signed INT) domain. Keep integer precision throughout.
		if id, err := strconv.ParseInt(string(entry), 10, 32); err == nil && id > 0 {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return slices.Compact(ids)
}

func notificationFilter(raw json.RawMessage) (string, bool) {
	var filter string
	if len(raw) != 0 && json.Unmarshal(raw, &filter) != nil {
		return "", false
	}
	switch filter {
	case "", "notify_online", "notify_offline", "notify_state_change":
		return filter, true
	default:
		return "", false
	}
}

func validNotificationPhotoKey(cameraID int64, key string) bool {
	base := key[strings.LastIndexByte(key, '/')+1:]
	canonical, err := motionstore.Key(cameraID, base)
	return err == nil && key == canonical
}

func notificationInlinePhoto(raw json.RawMessage) []byte {
	if len(raw) == 0 || len(raw) > base64.StdEncoding.EncodedLen(maxNotificationInlinePhoto)+2 {
		return nil
	}
	var encoded string
	if json.Unmarshal(raw, &encoded) != nil || strings.ContainsAny(encoded, "\r\n") {
		return nil
	}
	data, err := base64.StdEncoding.Strict().DecodeString(encoded)
	if err != nil || len(data) > maxNotificationInlinePhoto || len(data) == 0 {
		return nil
	}
	return data
}

// Do not return or wrap driver/scan diagnostics, which may contain job data.
func notificationLoadError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return ErrNotificationLoadDB
}
