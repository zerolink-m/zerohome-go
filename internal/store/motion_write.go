package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	ErrInvalidMotionDetection Error = "invalid motion detection data"
	ErrMotionCameraIneligible Error = "camera is not eligible for motion writes"
	ErrMotionWriteDB          Error = "motion write database operation failed"
)

// MotionDetection is already processed metadata for a single camera. The
// bounding box uses image pixels; confidence and object size are fractions.
// An empty LicensePlate is stored as NULL.
type MotionDetection struct {
	DetectedAt             int64 // Unix seconds
	ObjectType             string
	Confidence, ObjectSize float64
	X, Y, Width, Height    int64
	LicensePlate           string
}

// MotionWriteResult contains only committed identifiers. A zero JobID means
// that the event was saved without a job; a zero EventID means no event matched.
type MotionWriteResult struct {
	EventID, JobID int64
	PhotoKey       string
}

const eligibleMotionCamera = `c.id = ? AND c.enabled = 1 AND c.connection_resource_id IS NULL
  AND c.motion_paused IS FALSE AND o.motion_detection_allowed = 1`

const lockMotionWriteCamera = `SELECT c.owner, c.name FROM cams AS c
JOIN users AS o ON o.id = c.owner
WHERE ` + eligibleMotionCamera + ` FOR SHARE`

const motionDirectGrant = `SELECT 1 FROM invitations AS i WHERE i.device_type = 'cams' AND i.device_id = p.device_id
      AND i.status = 'accepted' AND ` + directRecipientMatch

// The flag column appended below is chosen exclusively by the object-type
// allowlist. Match the cluster's direct-invitation rule, not history access
// (which can also come from a connection invitation). Compare fractions at
// the same FLOAT precision used to store events and thresholds.
const selectMotionWritePreferences = `SELECT u.id, p.enabled = 1, p.motion_license_plate_ocr = 1 FROM push_settings AS p
JOIN users AS u ON u.id = p.user_id
WHERE p.device_type = 'cams' AND p.device_id = ? AND u.id > 0 AND p.motion_detection_enabled = 1
  AND p.motion_min_confidence BETWEEN 0 AND CAST(? AS FLOAT)
  AND p.motion_min_object_size BETWEEN 0 AND CAST(? AS FLOAT)
  AND (u.id = ? OR u.role = 'admin' OR EXISTS (` + motionDirectGrant + ` FOR SHARE)) AND p.motion_detect_`

const insertMotionEvent = `INSERT INTO motion_events
(cam_id, detected_at, object_type, confidence, object_size, license_plate,
 photo_filename, photo_key, photo_state, bbox_x, bbox_y, bbox_width, bbox_height, notified_user_ids)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'uploading', ?, ?, ?, ?, ?)`

// PersistMotionDetection is for a trusted, camera-bound detector only. The
// caller must source cameraID from its own session, not a request or the event,
// and enforce worker activation and any lease. User/API principals do not
// grant access to this primitive. Paused cameras are always refused.
//
// Matching preferences are read in this transaction. At least one must match
// to save an event; only matches with push enabled are recorded as recipients.
// A supplied plate is kept only if a matching preference enables OCR.
// This is the first transaction of Python's local-photo flow: the photo starts
// uploading, but this method does not handle bytes or finalize the photo state.
// It does not activate a worker or dispatch notifications.
func (s Store) PersistMotionDetection(ctx context.Context, cameraID int64, d MotionDetection) (MotionWriteResult, error) {
	return s.persistMotionDetection(ctx, cameraID, d, nil)
}

// PersistLeasedMotionDetection additionally fences the event and notification
// job against changes to the camera's motion assignment until commit.
func (s Store) PersistLeasedMotionDetection(ctx context.Context, cameraID int64, d MotionDetection, lease ClusterLease) (MotionWriteResult, error) {
	if lease.Function != "motion" || lease.ResourceID != cameraID || !validClusterLeaseToken(lease) {
		return MotionWriteResult{}, ErrInvalidClusterLease
	}
	return s.persistMotionDetection(ctx, cameraID, d, &lease)
}

func (s Store) persistMotionDetection(ctx context.Context, cameraID int64, d MotionDetection, lease *ClusterLease) (MotionWriteResult, error) {
	var zero MotionWriteResult
	objectName, symbol, ok := motionObject(d.ObjectType)
	if !ok || !validMotionDetection(cameraID, d) {
		return zero, ErrInvalidMotionDetection
	}
	if s.DB == nil {
		return zero, ErrNoDB
	}

	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return zero, motionWriteError(ctx)
	}
	defer tx.Rollback()
	var owner int64
	var cameraName sql.NullString
	err = tx.QueryRowContext(ctx, lockMotionWriteCamera, cameraID).Scan(&owner, &cameraName)
	if errors.Is(err, sql.ErrNoRows) {
		return zero, ErrMotionCameraIneligible
	}
	if err != nil {
		return zero, motionWriteError(ctx)
	}
	matched, allowPlate, recipients, err := readMotionWritePreferences(ctx, tx, cameraID, owner, d)
	if err != nil {
		return zero, motionWriteError(ctx)
	}
	if !matched {
		return zero, nil
	}
	if !allowPlate {
		d.LicensePlate = ""
	}

	var suffix [16]byte
	rand.Read(suffix[:])
	// Use a v4 UUID suffix (in compact hex), as in the pinned session.
	suffix[6] = (suffix[6] & 0x0f) | 0x40
	suffix[8] = (suffix[8] & 0x3f) | 0x80
	filename := fmt.Sprintf("%d_%s_%x.jpg", d.DetectedAt, d.ObjectType, suffix)
	key := fmt.Sprintf("motion/%d/%s", cameraID, filename)
	idsJSON, err := json.Marshal(recipients)
	if err != nil {
		return zero, motionWriteError(ctx)
	}
	var plate any
	if d.LicensePlate != "" {
		plate = d.LicensePlate
	}
	if lease != nil {
		row, err := lockClusterLeaseRow(ctx, tx, lease.Function, cameraID)
		if err != nil {
			return zero, motionWriteError(ctx)
		}
		if !row.matches(*lease) {
			return zero, ErrInvalidClusterLease
		}
		// Sample after all lock waits. Renewals may have extended the row
		// since the worker captured its token; only the DB expiry matters.
		now, err := readClusterLeaseDBTime(ctx, tx)
		if err != nil {
			return zero, motionWriteError(ctx)
		}
		if row.expiresAt <= now {
			return zero, ErrInvalidClusterLease
		}
	}
	event, err := tx.ExecContext(ctx, insertMotionEvent, cameraID, d.DetectedAt, d.ObjectType, d.Confidence,
		d.ObjectSize, plate, filename, key, d.X, d.Y, d.Width, d.Height, string(idsJSON))
	if err != nil {
		return zero, motionWriteError(ctx)
	}
	eventID, err := event.LastInsertId()
	if err != nil || eventID <= 0 {
		return zero, motionWriteError(ctx)
	}

	out := MotionWriteResult{EventID: eventID, PhotoKey: key}
	if len(recipients) != 0 {
		name := cameraName.String
		if name == "" {
			name = strconv.FormatInt(cameraID, 10)
		}
		message := fmt.Sprintf("%s Обнаружен %s на камере \"%s\"\n\nВремя: %s\nУверенность: %d%%",
			symbol, objectName, name, time.Unix(d.DetectedAt, 0).Format("02.01.2006 15:04:05"), int(d.Confidence*100))
		if d.LicensePlate != "" {
			message += "\nНомер машины: " + d.LicensePlate
		}
		out.JobID, err = enqueueMotionNotification(ctx, tx, cameraID, d.DetectedAt, message, key,
			motionNotificationPayload{ObjectType: d.ObjectType, UserIDs: recipients})
		if err != nil || out.JobID <= 0 {
			return zero, motionWriteError(ctx)
		}
	}
	if err = tx.Commit(); err != nil {
		return zero, motionWriteError(ctx)
	}
	return out, nil
}

func readMotionWritePreferences(ctx context.Context, tx *sql.Tx, cameraID, owner int64, d MotionDetection) (matched, allowPlate bool, recipients []int64, err error) {
	rows, err := tx.QueryContext(ctx, selectMotionWritePreferences+d.ObjectType+` = 1 ORDER BY u.id FOR SHARE`, cameraID, d.Confidence, d.ObjectSize, owner)
	if err != nil {
		return false, false, nil, err
	}
	defer rows.Close()
	recipients = []int64{} // Persist [] rather than null when no push matches.
	for rows.Next() {
		var id int64
		var enabled, ocr bool
		if err := rows.Scan(&id, &enabled, &ocr); err != nil {
			return false, false, nil, err
		}
		matched = true
		allowPlate = allowPlate || ocr
		if enabled && (len(recipients) == 0 || recipients[len(recipients)-1] != id) {
			recipients = append(recipients, id)
		}
	}
	return matched, allowPlate, recipients, rows.Err()
}

func motionObject(kind string) (name, symbol string, ok bool) {
	switch kind {
	case "person":
		return "человек", "\U0001f6b6", true
	case "dog":
		return "собака", "\U0001f415", true
	case "cat":
		return "кошка", "\U0001f408", true
	case "car":
		return "машина", "\U0001f697", true
	default:
		return "", "", false
	}
}

func validMotionDetection(cameraID int64, d MotionDetection) bool {
	const lastUnixSecondOfYear9999 = 253402300799
	return cameraID > 0 && cameraID <= math.MaxInt32 && d.DetectedAt > 0 && d.DetectedAt <= lastUnixSecondOfYear9999 &&
		d.Confidence >= 0 && d.Confidence <= 1 && d.ObjectSize >= 0 && d.ObjectSize <= 1 &&
		d.X >= 0 && d.Y >= 0 && d.Width > 0 && d.Height > 0 &&
		d.X <= math.MaxInt32-d.Width && d.Y <= math.MaxInt32-d.Height &&
		(d.LicensePlate == "" || (d.ObjectType == "car" && utf8.ValidString(d.LicensePlate) &&
			utf8.RuneCountInString(d.LicensePlate) <= 20 && strings.TrimSpace(d.LicensePlate) != "" &&
			strings.IndexFunc(d.LicensePlate, unicode.IsControl) == -1))
}

// Do not return or wrap driver/scan diagnostics, which may contain row data.
func motionWriteError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return ErrMotionWriteDB
}
