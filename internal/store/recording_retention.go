package store

import (
	"context"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/recording"
)

// RecordingActivitySource must account for all readers and writers of this
// camera under the resolved operator root, including other processes. If it
// cannot, it must return an error or leave the unknown list nil.
type RecordingActivitySource func(ctx context.Context, root string, cameraID int64) (recording.ActivitySnapshot, error)

// PreviewRecordingRetention is an administrative, point-in-time preview, not
// permission to delete. Neither camera configuration nor activity is locked
// during the scan. Never use a persisted directory as the filesystem root.
func (s Store) PreviewRecordingRetention(ctx context.Context, p Principal, cameraID int64, asOf time.Time, maxAge time.Duration, source RecordingActivitySource) ([]recording.Metadata, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p.UserID <= 0 || p.Role != "admin" {
		return nil, ErrForbidden
	}
	if source == nil || cameraID <= 0 || asOf.IsZero() || maxAge <= 0 {
		return nil, recording.ErrRetentionPolicy
	}
	root, err := ResolveRecordingRoot(s.RecordingRoot)
	if err != nil || root == "" {
		return nil, ErrRecordingNotConfigured
	}
	dir, err := s.ReadCameraRecordingDirectory(ctx, p, cameraID)
	if err != nil {
		return nil, err
	}
	if !MatchesCameraRecordingDirectory(root, cameraID, dir.Path) {
		return nil, ErrRecordingNotConfigured
	}
	snapshot, err := source(ctx, root, cameraID)
	if err != nil {
		return nil, err
	}
	ids, err := snapshot.ActiveIDs(cameraID)
	if err != nil {
		return nil, err
	}
	return recording.RetentionCandidates(ctx, root, cameraID, recording.RetentionPolicy{
		AsOf: asOf, MaxAge: maxAge, ActiveIDs: ids,
	})
}
