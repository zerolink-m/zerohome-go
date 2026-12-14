package motion

import (
	"bytes"
	"context"
	"errors"
	"image"
	"image/jpeg"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/media/motionstore"
	"github.com/zerolink-m/zerohome-go/internal/motion"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type leasedPhotoStore struct {
	store.Store
	lease store.ClusterLease
}

func (s leasedPhotoStore) PersistMotionDetection(ctx context.Context, id int64, d store.MotionDetection) (store.MotionWriteResult, error) {
	out, err := s.PersistLeasedMotionDetection(ctx, id, d, s.lease)
	if err == store.ErrInvalidClusterLease {
		return out, worker.ErrFenced
	}
	return out, err
}

// LocalPhotoWriter adapts motionframes' packed BGR24 output to SavePhoto.
// Install it as Config.WriteFrame on a leased motion worker. Event and job
// creation lock the SQL assignment; photo storage follows that commit.
func LocalPhotoWriter(db store.Store, photos *motionstore.Local) (motion.FrameWriter, error) {
	if db.DB == nil || photos == nil {
		return nil, motion.ErrInvalidPhotoUpload
	}
	return photoWriter(db, func(ctx context.Context, repo leasedPhotoStore, id int64, d store.MotionDetection, data []byte) (store.MotionWriteResult, error) {
		out, _, err := motion.SavePhoto(ctx, repo, photos, id, d, data)
		return out, err
	}), nil
}

// S3PhotoWriter is an opt-in Config.WriteFrame for leased motion workers.
// As with LocalPhotoWriter, upload failure alone leaves a failed photo, not
// a failed detection. Never replay a detection with committed IDs on error.
func S3PhotoWriter(db store.Store, photos *motionstore.S3) (motion.FrameWriter, error) {
	if db.DB == nil || photos == nil {
		return nil, motion.ErrInvalidPhotoUpload
	}
	return photoWriter(db, func(ctx context.Context, repo leasedPhotoStore, id int64, d store.MotionDetection, data []byte) (store.MotionWriteResult, error) {
		upload := &s3Upload{ctx: ctx, cameraID: id, photos: photos}
		out, state, err := motion.SavePhoto(ctx, repo, upload, id, d, data)
		// SavePhoto already handles cleanup for acknowledged PUTs. A lost
		// response on every attempt can also leave bytes at this fresh key.
		if upload.ambiguous {
			discard := state == store.MotionPhotoFailed
			if !discard {
				recovery, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				defer cancel()
				ok, checkErr := repo.CanDiscardMotionPhoto(recovery, id, out)
				discard = ok && checkErr == nil
				err = errors.Join(err, checkErr)
			}
			if discard && upload.Delete(out.PhotoKey) != nil {
				err = errors.Join(err, motion.ErrPhotoCleanup)
			}
		}
		return out, err
	}), nil
}

// One adapter per detection, shared only by its two same-key attempts.
type s3Upload struct {
	ctx       context.Context
	cameraID  int64
	photos    *motionstore.S3
	ambiguous bool
}

func (u *s3Upload) Put(key string, data []byte) error {
	err := u.photos.PutScopedContext(u.ctx, u.cameraID, key, data)
	u.ambiguous = err != nil && !errors.Is(err, motionstore.ErrTooLarge) && !errors.Is(err, motionstore.ErrInvalidKey)
	return err
}

func (u *s3Upload) Delete(key string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(u.ctx), 5*time.Second)
	defer cancel()
	return u.photos.DeleteScopedContext(ctx, u.cameraID, key)
}

func photoWriter(db store.Store, save func(context.Context, leasedPhotoStore, int64, store.MotionDetection, []byte) (store.MotionWriteResult, error)) motion.FrameWriter {
	return func(ctx context.Context, id int64, d store.MotionDetection, f motion.Frame) (store.MotionWriteResult, error) {
		if err := ctx.Err(); err != nil {
			return store.MotionWriteResult{}, err
		}
		lease, ok := worker.CurrentLease(ctx)
		if !ok || lease.Function != "motion" || lease.ResourceID != id {
			return store.MotionWriteResult{}, worker.ErrFenced
		}
		if f.Width != 640 || f.Height != 360 || len(f.Pixels) != 640*360*3 {
			return store.MotionWriteResult{}, motion.ErrInvalidPhotoUpload
		}
		img := image.NewRGBA(image.Rect(0, 0, int(f.Width), int(f.Height)))
		for i, j := 0, 0; i < len(f.Pixels); i, j = i+3, j+4 {
			img.Pix[j], img.Pix[j+1], img.Pix[j+2], img.Pix[j+3] = f.Pixels[i+2], f.Pixels[i+1], f.Pixels[i], 255
		}
		var buf bytes.Buffer
		if err := jpeg.Encode(&buf, img, nil); err != nil {
			return store.MotionWriteResult{}, err
		}
		if err := checkGrant(ctx, lease); err != nil {
			return store.MotionWriteResult{}, err
		}
		return save(ctx, leasedPhotoStore{db, lease}, id, d, buf.Bytes())
	}
}
