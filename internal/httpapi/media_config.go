package httpapi

import (
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/motionstore"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// MotionPhotoReader must enforce the camera scope and bound object size.
// Both motionstore.Local and motionstore.S3 implement this read-only contract.
type MotionPhotoReader interface {
	GetScoped(cameraID int64, key string) ([]byte, error)
}

// RecordingRetentionPreview opts the ordinary API into a Go-only dry run.
// External must cover every reader and writer outside the resolved tracker
// and process-local recorder, including other handlers and processes.
type RecordingRetentionPreview struct {
	MaxAge   time.Duration
	External store.RecordingActivitySource
}

// MediaConfig controls opt-in media delivery. The zero value leaves media
// routes disabled. Use the same resolved root in the store for recording share
// issuance.
type MediaConfig struct {
	RecordingRoot string
	// Resolve initializes RecordingReaders for enabled roots. Retain the
	// resolved config to compose ActivitySource for retention previews.
	RecordingReaders *RecordingReaders
	RetentionPreview *RecordingRetentionPreview
	// EnableCameraMotionControl exposes persisted pause intent in ordinary mode only.
	EnableCameraMotionControl bool
	// The caller owns these stores for the handler lifetime. Only events
	// without an object key may use the legacy local layout.
	MotionPhotoStore       MotionPhotoReader
	MotionPhotoLegacyStore *motionstore.Local
	// AllowQuiescentCameraDelete is only for an isolated deployment without
	// Python/media workers. Database predicates alone cannot fence them.
	AllowQuiescentCameraDelete bool
	// AllowQuiescentUserDelete has the same isolated-deployment requirement.
	AllowQuiescentUserDelete bool
	// AllowQuiescentSwitchDelete is only for an isolated deployment without
	// Python, provider, or notification workers.
	AllowQuiescentSwitchDelete bool
	// AllowQuiescentConnectionDelete requires an isolated deployment without
	// provider, synchronization, or other external workers.
	AllowQuiescentConnectionDelete bool
	// AllowQuiescentMotionEventDelete requires isolation from motion, photo and notification workers.
	AllowQuiescentMotionEventDelete bool
}

// Resolve validates the configuration without accessing the filesystem.
func (c MediaConfig) Resolve() (MediaConfig, error) {
	root, err := store.ResolveRecordingRoot(c.RecordingRoot)
	if err != nil {
		return MediaConfig{}, err
	}
	if c.RecordingReaders != nil && (root == "" || c.RecordingReaders.root != root) {
		return MediaConfig{}, store.ErrRecordingNotConfigured
	}
	if root != "" && c.RecordingReaders == nil {
		c.RecordingReaders = &RecordingReaders{root: root, byDir: make(map[string]map[string]int)}
	}
	c.RecordingRoot = root
	return c, nil
}
