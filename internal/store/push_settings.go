package store

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"time"
)

const (
	ErrPushDeviceNotFound       Error = "push settings device not found"
	ErrInvalidPushSettingsPatch Error = "invalid push settings patch"
	errPushSettingsStore        Error = "push settings database operation failed"
)

// PushSettings contains only a user's preferences, not notification delivery
// configuration or device connection metadata.
type PushSettings struct {
	ID                     int64   `json:"id"`
	UserID                 int64   `json:"user_id"`
	DeviceType             string  `json:"device_type"`
	DeviceID               int64   `json:"device_id"`
	Enabled                int     `json:"enabled"`
	MotionDetectionEnabled int     `json:"motion_detection_enabled"`
	MotionMinConfidence    float64 `json:"motion_min_confidence"`
	MotionMinObjectSize    float64 `json:"motion_min_object_size"`
	MotionDetectPerson     int     `json:"motion_detect_person"`
	MotionDetectDog        int     `json:"motion_detect_dog"`
	MotionDetectCat        int     `json:"motion_detect_cat"`
	MotionDetectCar        int     `json:"motion_detect_car"`
	MotionLicensePlateOCR  int     `json:"motion_license_plate_ocr"`
	NotifyOffline          int     `json:"notify_offline"`
	NotifyOnline           int     `json:"notify_online"`
	NotifyStateChange      int     `json:"notify_state_change"`
	CreatedAt              int64   `json:"created_at"`
	UpdatedAt              int64   `json:"updated_at"`
}

// PushSettingsPatch holds only the supplied fields, using 0 or 1 for flags.
type PushSettingsPatch map[string]float64

type pushSettingField struct {
	flag      *int
	threshold *float64
}

func (s *PushSettings) field(name string) pushSettingField {
	switch name {
	case "enabled":
		return pushSettingField{flag: &s.Enabled}
	case "motion_detection_enabled":
		return pushSettingField{flag: &s.MotionDetectionEnabled}
	case "motion_min_confidence":
		return pushSettingField{threshold: &s.MotionMinConfidence}
	case "motion_min_object_size":
		return pushSettingField{threshold: &s.MotionMinObjectSize}
	case "motion_detect_person":
		return pushSettingField{flag: &s.MotionDetectPerson}
	case "motion_detect_dog":
		return pushSettingField{flag: &s.MotionDetectDog}
	case "motion_detect_cat":
		return pushSettingField{flag: &s.MotionDetectCat}
	case "motion_detect_car":
		return pushSettingField{flag: &s.MotionDetectCar}
	case "motion_license_plate_ocr":
		return pushSettingField{flag: &s.MotionLicensePlateOCR}
	case "notify_offline":
		return pushSettingField{flag: &s.NotifyOffline}
	case "notify_online":
		return pushSettingField{flag: &s.NotifyOnline}
	case "notify_state_change":
		return pushSettingField{flag: &s.NotifyStateChange}
	}
	return pushSettingField{}
}

// PushSettingKind identifies an allowed field and whether it is a 0/1 flag.
func PushSettingKind(name string) (flag, known bool) {
	f := new(PushSettings).field(name)
	return f.flag != nil, f.flag != nil || f.threshold != nil
}

const (
	pushCameraOwnerSQL = `SELECT owner FROM cams WHERE id = ? FOR UPDATE`
	pushSwitchOwnerSQL = `SELECT owner FROM switches WHERE id = ? FOR UPDATE`
	pushInvitationSQL  = `SELECT EXISTS (SELECT 1 FROM invitations AS i JOIN users AS u ON u.id = ?
		WHERE i.device_type = ? AND i.device_id = ? AND i.status = 'accepted'
		AND CAST(LOWER(i.email) AS BINARY) = CAST(LOWER(u.email) AS BINARY))`
	pushSettingsKeySQL    = ` WHERE user_id = ? AND device_type = ? AND device_id = ?`
	selectPushSettingsSQL = `SELECT id, user_id, device_type, device_id, enabled, motion_detection_enabled,
		motion_min_confidence, motion_min_object_size, motion_detect_person, motion_detect_dog, motion_detect_cat,
		motion_detect_car, motion_license_plate_ocr, notify_offline, notify_online, notify_state_change, created_at, updated_at
		FROM push_settings` + pushSettingsKeySQL + ` FOR UPDATE`
	insertPushSettingsSQL = `INSERT INTO push_settings (user_id, device_type, device_id, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?) ON DUPLICATE KEY UPDATE id = id`
	updatePushSettingsSQL = `UPDATE push_settings SET enabled = ?, motion_detection_enabled = ?, motion_min_confidence = ?,
		motion_min_object_size = ?, motion_detect_person = ?, motion_detect_dog = ?, motion_detect_cat = ?, motion_detect_car = ?,
		motion_license_plate_ocr = ?, notify_offline = ?, notify_online = ?, notify_state_change = ?, updated_at = ?` + pushSettingsKeySQL
)

// GetOrPatchPushSettings checks device access, ensures defaults exist, then
// applies a partial update if supplied. It never schedules a notification.
func (s Store) GetOrPatchPushSettings(ctx context.Context, p Principal, deviceType string, deviceID int64, patch PushSettingsPatch, now time.Time) (PushSettings, bool, error) {
	if p.UserID <= 0 {
		return PushSettings{}, false, ErrForbidden
	}
	var ownerSQL string
	switch deviceType {
	case "cams":
		ownerSQL = pushCameraOwnerSQL
	case "switches":
		ownerSQL = pushSwitchOwnerSQL
	default:
		return PushSettings{}, false, ErrPushDeviceNotFound
	}
	for name, value := range patch {
		flag, known := PushSettingKind(name)
		if !known || math.IsNaN(value) || value < 0 || value > 1 || flag && value != 0 && value != 1 {
			return PushSettings{}, false, ErrInvalidPushSettingsPatch
		}
	}
	if s.DB == nil {
		return PushSettings{}, false, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return PushSettings{}, false, errPushSettingsStore
	}
	defer tx.Rollback()

	// Do not use the metadata-read visibility rules here: accepted direct
	// invitations match the user's current email even for a disabled device.
	// Connection invitations and recipient IDs do not grant access here.
	var owner int64
	err = tx.QueryRowContext(ctx, ownerSQL, deviceID).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) {
		return PushSettings{}, false, ErrPushDeviceNotFound
	}
	if err != nil {
		return PushSettings{}, false, errPushSettingsStore
	}
	if p.Role != "admin" && owner != p.UserID {
		var invited bool
		if err := tx.QueryRowContext(ctx, pushInvitationSQL, p.UserID, deviceType, deviceID).Scan(&invited); err != nil {
			return PushSettings{}, false, errPushSettingsStore
		}
		if !invited {
			return PushSettings{}, false, ErrForbidden
		}
	}

	row := tx.QueryRowContext(ctx, selectPushSettingsSQL, p.UserID, deviceType, deviceID)
	settings, err := scanPushSettings(row)
	if errors.Is(err, sql.ErrNoRows) {
		// Use the pinned schema's defaults. The unique user/device key also
		// protects against another app inserting between SELECT and INSERT.
		if _, err := tx.ExecContext(ctx, insertPushSettingsSQL, p.UserID, deviceType, deviceID, now.Unix(), now.Unix()); err != nil {
			return PushSettings{}, false, errPushSettingsStore
		}
		settings, err = scanPushSettings(tx.QueryRowContext(ctx, selectPushSettingsSQL, p.UserID, deviceType, deviceID))
	}
	if err != nil {
		return PushSettings{}, false, errPushSettingsStore
	}

	changed := settings.apply(patch)
	if changed {
		if _, err := tx.ExecContext(ctx, updatePushSettingsSQL, settings.Enabled, settings.MotionDetectionEnabled,
			settings.MotionMinConfidence, settings.MotionMinObjectSize, settings.MotionDetectPerson, settings.MotionDetectDog,
			settings.MotionDetectCat, settings.MotionDetectCar, settings.MotionLicensePlateOCR, settings.NotifyOffline,
			settings.NotifyOnline, settings.NotifyStateChange, now.Unix(), p.UserID, deviceType, deviceID); err != nil {
			return PushSettings{}, false, errPushSettingsStore
		}
		settings, err = scanPushSettings(tx.QueryRowContext(ctx, selectPushSettingsSQL, p.UserID, deviceType, deviceID))
		if err != nil {
			return PushSettings{}, false, errPushSettingsStore
		}
	}
	if err := tx.Commit(); err != nil {
		return PushSettings{}, false, errPushSettingsStore
	}
	return settings, changed, nil
}

func scanPushSettings(row *sql.Row) (s PushSettings, err error) {
	err = row.Scan(&s.ID, &s.UserID, &s.DeviceType, &s.DeviceID, &s.Enabled, &s.MotionDetectionEnabled,
		&s.MotionMinConfidence, &s.MotionMinObjectSize, &s.MotionDetectPerson, &s.MotionDetectDog, &s.MotionDetectCat,
		&s.MotionDetectCar, &s.MotionLicensePlateOCR, &s.NotifyOffline, &s.NotifyOnline, &s.NotifyStateChange, &s.CreatedAt, &s.UpdatedAt)
	return s, err
}

func (s *PushSettings) apply(patch PushSettingsPatch) (changed bool) {
	for name, v := range patch {
		f := s.field(name)
		if f.flag != nil && *f.flag != int(v) {
			*f.flag, changed = int(v), true
		}
		// MySQL FLOAT has single precision. Treat the same stored value as a
		// no-op even if the driver returned a different decimal representation.
		if f.threshold != nil && float32(*f.threshold) != float32(v) {
			*f.threshold, changed = v, true
		}
	}
	return changed
}
