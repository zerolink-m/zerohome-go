package httpapi

import "github.com/zerolink-m/zerohome-go/internal/store"

// MediaConfig controls opt-in media delivery. The zero value leaves recording
// routes disabled. Use the same resolved root in the store for recording share
// issuance.
type MediaConfig struct {
	RecordingRoot string
	// AllowQuiescentCameraDelete is only for an isolated deployment without
	// Python/media workers. Database predicates alone cannot fence them.
	AllowQuiescentCameraDelete bool
	// AllowQuiescentUserDelete has the same isolated-deployment requirement.
	AllowQuiescentUserDelete bool
	// AllowQuiescentSwitchDelete is only for an isolated deployment without
	// Python, provider, or notification workers.
	AllowQuiescentSwitchDelete bool
}

// Resolve validates the configuration without accessing the filesystem.
func (c MediaConfig) Resolve() (MediaConfig, error) {
	root, err := store.ResolveRecordingRoot(c.RecordingRoot)
	if err != nil {
		return MediaConfig{}, err
	}
	c.RecordingRoot = root
	return c, nil
}
