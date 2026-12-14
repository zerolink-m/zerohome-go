package store

import (
	"context"
	"math"
)

// MotionPreference contains only the filters needed by the tracker, not
// recipient identities or push credentials.
type MotionPreference struct {
	Person, Dog, Cat, Car, PlateOCR bool
	MinConfidence, MinObjectSize    float64
}

const selectMotionPreferences = `SELECT p.motion_detect_person = 1, p.motion_detect_dog = 1,
  p.motion_detect_cat = 1, p.motion_detect_car = 1, p.motion_license_plate_ocr = 1,
  p.motion_min_confidence, p.motion_min_object_size
FROM cams AS c JOIN users AS o ON o.id = c.owner
JOIN push_settings AS p ON p.device_type = 'cams' AND p.device_id = c.id
JOIN users AS u ON u.id = p.user_id
WHERE ` + eligibleMotionCamera + ` AND u.id > 0 AND p.motion_detection_enabled = 1
  AND p.motion_min_confidence BETWEEN 0 AND 1 AND p.motion_min_object_size BETWEEN 0 AND 1
  AND (u.id = c.owner OR u.role = 'admin' OR EXISTS (` + motionDirectGrant + `))
  AND (p.motion_detect_person = 1 OR p.motion_detect_dog = 1 OR p.motion_detect_cat = 1 OR p.motion_detect_car = 1)
ORDER BY u.id`

// LoadMotionPreferences supplies LiveConfig.LoadPreferences for a trusted
// camera worker. A single snapshot checks eligibility and direct grants;
// connection-only access never authorizes local detection. Push may be off.
// This read does not replace the transactional checks at event persistence.
func (s Store) LoadMotionPreferences(ctx context.Context, cameraID int64) ([]MotionPreference, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cameraID <= 0 || cameraID > math.MaxInt32 {
		return nil, ErrInvalidMotionDetection
	}
	if s.DB == nil {
		return nil, ErrNoDB
	}
	rows, err := s.DB.QueryContext(ctx, selectMotionPreferences, cameraID)
	if err != nil {
		return nil, motionWriteError(ctx)
	}
	defer rows.Close()
	var prefs []MotionPreference
	for rows.Next() {
		var p MotionPreference
		if err := rows.Scan(&p.Person, &p.Dog, &p.Cat, &p.Car, &p.PlateOCR, &p.MinConfidence, &p.MinObjectSize); err != nil {
			return nil, motionWriteError(ctx)
		}
		prefs = append(prefs, p)
	}
	if rows.Err() != nil || ctx.Err() != nil {
		return nil, motionWriteError(ctx)
	}
	return prefs, nil
}
