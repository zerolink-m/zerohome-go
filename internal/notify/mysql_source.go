package notify

import (
	"context"
	"errors"
	"strings"

	"github.com/zerolink-m/zerohome-go/internal/media/motionstore"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// JobLoader supplies only live, claim-scoped jobs and event-validated keys.
type JobLoader interface {
	LoadNotificationJob(context.Context, store.NotificationClaim) (store.NotificationDeliveryJob, error)
}

// ScopedPhotoReader must enforce camera isolation and a bounded object read.
// Local and S3 should be opened with a limit of at most 10 MiB for Telegram.
type ScopedPhotoReader interface {
	GetScoped(cameraID int64, key string) ([]byte, error)
}

// Remote readers can interrupt in-flight reads when the worker loses its claim.
type contextualPhotoReader interface {
	GetScopedContext(context.Context, int64, string) ([]byte, error)
}

func readScopedPhoto(ctx context.Context, photos ScopedPhotoReader, id int64, key string) ([]byte, error) {
	if reader, ok := photos.(contextualPhotoReader); ok {
		return reader.GetScopedContext(ctx, id, key)
	}
	return photos.GetScoped(id, key)
}

// MySQLSource adapts the private store read to Source. With no photo reader
// only inline photos are prepared. No transaction spans object storage I/O.
type MySQLSource struct {
	Store  JobLoader
	Photos ScopedPhotoReader
}

var _ Source = MySQLSource{}

func (s MySQLSource) Load(ctx context.Context, claim store.NotificationClaim) (Job, error) {
	if s.Store == nil {
		return Job{}, ErrLoad
	}
	job, err := s.Store.LoadNotificationJob(ctx, claim)
	if err != nil {
		return Job{}, err
	}
	if err := ctx.Err(); err != nil {
		return Job{}, err
	}
	if s.Photos != nil && len(job.RecipientIDs) != 0 && len(job.Photo) == 0 &&
		job.Kind == "motion" && job.DeviceType == "cams" && job.PhotoKey != "" {
		name := job.PhotoKey[strings.LastIndexByte(job.PhotoKey, '/')+1:]
		if key, err := motionstore.Key(job.DeviceID, name); err == nil && key == job.PhotoKey {
			photo, err := readScopedPhoto(ctx, s.Photos, job.DeviceID, key)
			if ctx.Err() != nil {
				return Job{}, ctx.Err()
			}
			switch {
			case errors.Is(err, motionstore.ErrTooLarge), errors.Is(err, motionstore.ErrInvalidKey):
				// Permanently unusable attachment: send text instead.
			case err != nil:
				return Job{}, ErrLoad // Retry storage failures without leaking diagnostics.
			case len(photo) <= telegramPhotoLimit:
				job.Photo = photo // A missing object is nil, not a read error.
			}
		}
	}
	return Job{
		Message: Message{
			Kind: job.Kind, DeviceType: job.DeviceType, DeviceID: job.DeviceID,
			Text: job.Text, PhotoKey: job.PhotoKey, Photo: job.Photo,
		},
		RecipientIDs: job.RecipientIDs,
		DeliveredIDs: job.DeliveredIDs,
	}, nil
}
