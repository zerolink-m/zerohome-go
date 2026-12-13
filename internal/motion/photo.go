package motion

import (
	"context"
	"errors"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var (
	ErrInvalidPhotoUpload = errors.New("motion photo upload requires local storage and JPEG bytes")
	ErrPhotoFinalizeFence = errors.New("motion photo no longer matches the uploading event")
	ErrPhotoCleanup       = errors.New("could not remove unfinalized motion photo")
)

// PhotoWriteStore is implemented by store.Store. The persistence method
// commits the event and any notification job before the photo is written.
// FinalizeMotionPhoto and CanDiscardMotionPhoto use the same primary database.
type PhotoWriteStore interface {
	Store
	FinalizeMotionPhoto(context.Context, int64, store.MotionWriteResult, store.MotionPhotoState) (bool, error)
	CanDiscardMotionPhoto(context.Context, int64, store.MotionWriteResult) (bool, error)
}

// LocalPhotos is implemented by motionstore.Local. Put must publish atomically
// on success and clean up its temporary file on failure. Delete is idempotent.
// These operations are synchronous; cancellation is checked between calls.
type LocalPhotos interface {
	Put(key string, data []byte) error
	Delete(key string) error
}

// SavePhoto persists a trusted camera-bound detection and saves its already
// encoded JPEG in the local photo store. It owns this fresh key exclusively;
// do not hand the result to another uploader or reuse the key. As in Python,
// an unsuccessful upload after two attempts is a committed failed photo, not
// an event or notification failure. No match returns a zero result and empty
// state. If finalization errors, the committed IDs are still returned so the
// caller won't mistake the error for a failed insert and create a duplicate.
// An empty state on error means this call did not confirm a terminal state.
// Recovery is best effort; a crash or DB outage can leave a row uploading or
// a file unconfirmed. This does not activate a worker or dispatch notifications.
func SavePhoto(ctx context.Context, db PhotoWriteStore, photos LocalPhotos, cameraID int64, detection store.MotionDetection, jpeg []byte) (store.MotionWriteResult, store.MotionPhotoState, error) {
	if db == nil || photos == nil || len(jpeg) == 0 {
		return store.MotionWriteResult{}, "", ErrInvalidPhotoUpload
	}
	if err := ctx.Err(); err != nil {
		return store.MotionWriteResult{}, "", err
	}
	out, err := db.PersistMotionDetection(ctx, cameraID, detection)
	if err != nil || out.EventID == 0 {
		return out, "", err
	}

	state := store.MotionPhotoFailed
	for attempt := 0; attempt < 2 && ctx.Err() == nil; attempt++ {
		if photos.Put(out.PhotoKey, jpeg) == nil {
			state = store.MotionPhotoReady
			break
		}
	}

	err = ctx.Err()
	if err == nil {
		ok, finalizeErr := db.FinalizeMotionPhoto(ctx, cameraID, out, state)
		if finalizeErr == nil && ok {
			return out, state, nil
		}
		err = finalizeErr
		if err == nil {
			err = ErrPhotoFinalizeFence
		}
	}

	// A failed COMMIT response may still mean the photo is ready. Abort only
	// via the uploading fence; never unlink a ready or unverified object.
	// Use a short fresh context even if the request/session was canceled.
	recovery, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	ok, recoveryErr := db.FinalizeMotionPhoto(recovery, cameraID, out, store.MotionPhotoFailed)
	var confirmed store.MotionPhotoState
	if recoveryErr == nil && ok {
		confirmed = store.MotionPhotoFailed
	}
	if state == store.MotionPhotoReady {
		discard := confirmed == store.MotionPhotoFailed
		if !discard {
			var checkErr error
			discard, checkErr = db.CanDiscardMotionPhoto(recovery, cameraID, out)
			if checkErr != nil {
				discard = false
				recoveryErr = errors.Join(recoveryErr, checkErr)
			}
		}
		if discard && photos.Delete(out.PhotoKey) != nil {
			recoveryErr = errors.Join(recoveryErr, ErrPhotoCleanup)
		}
	}
	return out, confirmed, errors.Join(err, recoveryErr)
}
