package store

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"strings"

	"github.com/zerolink-m/zerohome-go/internal/media/motionstore"
)

type MotionPhotoState string

const (
	MotionPhotoReady  MotionPhotoState = "ready"
	MotionPhotoFailed MotionPhotoState = "failed"

	ErrInvalidMotionPhoto Error = "invalid motion photo write reference or state"
)

const updateMotionPhotoState = `UPDATE motion_events SET photo_state = ?
WHERE id = ? AND cam_id = ? AND CAST(photo_filename AS BINARY) = CAST(? AS BINARY)
  AND CAST(photo_key AS BINARY) = CAST(? AS BINARY) AND CAST(photo_state AS BINARY) = 'uploading'`

// FinalizeMotionPhoto performs the second transaction of the local photo flow.
// Only the exact uploading event returned by PersistMotionDetection can move
// to a terminal state. A false result with no error means the fence did not
// match. Neither terminal state can be rewritten, and the job is untouched.
// This is for the trusted writer that owns the generated key, not API callers.
func (s Store) FinalizeMotionPhoto(ctx context.Context, cameraID int64, write MotionWriteResult, state MotionPhotoState) (bool, error) {
	filename, valid := motionPhotoWriteFilename(cameraID, write)
	if !valid || (state != MotionPhotoReady && state != MotionPhotoFailed) {
		return false, ErrInvalidMotionPhoto
	}
	if s.DB == nil {
		return false, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return false, motionWriteError(ctx)
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, updateMotionPhotoState, string(state), write.EventID, cameraID, filename, write.PhotoKey)
	if err != nil {
		return false, motionWriteError(ctx)
	}
	n, err := res.RowsAffected()
	if err != nil || n < 0 || n > 1 {
		return false, motionWriteError(ctx)
	}
	if n == 0 {
		return false, nil
	}
	if err := tx.Commit(); err != nil {
		return false, motionWriteError(ctx)
	}
	return true, nil
}

const readMotionPhotoForDiscard = `SELECT cam_id, photo_filename, photo_key, photo_state FROM motion_events WHERE id = ?`

// CanDiscardMotionPhoto checks whether a successfully written object is safe
// to remove after an unsuccessful or ambiguous finalization. An uploading,
// ready, or unknown state with the same key is not safe to discard. This is
// only for the original writer of a fresh key: keys are never shared or reused,
// and a terminal or removed reference never reverts to uploading.
func (s Store) CanDiscardMotionPhoto(ctx context.Context, cameraID int64, write MotionWriteResult) (bool, error) {
	filename, valid := motionPhotoWriteFilename(cameraID, write)
	if !valid {
		return false, ErrInvalidMotionPhoto
	}
	if s.DB == nil {
		return false, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return false, motionWriteError(ctx)
	}
	defer tx.Rollback()
	var cam int64
	var storedFilename string
	var key, state sql.NullString
	err = tx.QueryRowContext(ctx, readMotionPhotoForDiscard, write.EventID).Scan(&cam, &storedFilename, &key, &state)
	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}
	if err != nil {
		return false, motionWriteError(ctx)
	}
	return !key.Valid || key.String != write.PhotoKey ||
		(cam == cameraID && storedFilename == filename && state.String == string(MotionPhotoFailed)), nil
}

func motionPhotoWriteFilename(cameraID int64, write MotionWriteResult) (string, bool) {
	if cameraID <= 0 || cameraID > math.MaxInt32 || write.EventID <= 0 || len(write.PhotoKey) > 255 {
		return "", false
	}
	_, filename, _ := strings.Cut(strings.TrimPrefix(write.PhotoKey, "motion/"), "/")
	key, err := motionstore.Key(cameraID, filename)
	return filename, err == nil && key == write.PhotoKey
}
