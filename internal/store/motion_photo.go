package store

import (
	"context"
	"database/sql"
	"errors"
)

// MotionPhotoReference is private storage data, not an API projection.
type MotionPhotoReference struct {
	CameraID int64  `json:"-"`
	Filename string `json:"-"`
	Key      string `json:"-"`
}

// ReadMotionPhotoReference reads the locator and checks the same camera policy
// as motion metadata in one consistent snapshot. It never opens a file.
func (s Store) ReadMotionPhotoReference(ctx context.Context, p Principal, eventID int64) (MotionPhotoReference, error) {
	if p.UserID <= 0 {
		return MotionPhotoReference{}, ErrForbidden
	}
	if s.DB == nil {
		return MotionPhotoReference{}, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return MotionPhotoReference{}, err
	}
	defer tx.Rollback()

	var ref MotionPhotoReference
	var filename, key sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT cam_id, photo_filename, photo_key FROM motion_events WHERE id = ?`, eventID).
		Scan(&ref.CameraID, &filename, &key)
	if errors.Is(err, sql.ErrNoRows) {
		return MotionPhotoReference{}, ErrMotionEventNotFound
	}
	if err != nil {
		return MotionPhotoReference{}, err
	}
	if err := checkMotionCameraAccess(ctx, tx, p, ref.CameraID); err != nil {
		return MotionPhotoReference{}, err
	}
	if err := tx.Commit(); err != nil {
		return MotionPhotoReference{}, err
	}
	ref.Filename, ref.Key = filename.String, key.String
	return ref, nil
}
