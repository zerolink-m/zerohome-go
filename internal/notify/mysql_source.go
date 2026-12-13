package notify

import (
	"context"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

// MySQLSource adapts the private store read to Source. Constructing it does not
// start the worker or perform I/O. It supplies neither a Sink nor a transport.
type MySQLSource struct {
	Store store.Store
}

var _ Source = MySQLSource{}

func (s MySQLSource) Load(ctx context.Context, claim store.NotificationClaim) (Job, error) {
	job, err := s.Store.LoadNotificationJob(ctx, claim)
	if err != nil {
		return Job{}, err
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
