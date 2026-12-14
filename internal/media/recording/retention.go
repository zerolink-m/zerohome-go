package recording

import (
	"context"
	"errors"
	"iter"
	"slices"
	"strings"
	"time"
)

var (
	ErrRetentionPolicy = errors.New("invalid recording retention policy")
	ErrRetentionLimit  = errors.New("recording retention scan limit exceeded")
)

const (
	maxRetentionEntries = 100_000
	maxRetentionIDs     = 1024
)

type RetentionPolicy struct {
	AsOf   time.Time
	MaxAge time.Duration
	// ActiveIDs must be a complete snapshot for this camera. Pass an explicit
	// empty slice if none are active; nil means unknown and fails closed.
	ActiveIDs []string
}

// ActivitySnapshot covers one camera at a point in time. Each list must be
// complete and immutable; nil means unknown, even when the other list is known.
// Serving includes snapshot readers. Creating includes any named output still
// in progress. While a local recorder output has no ID, fail the snapshot.
type ActivitySnapshot struct {
	CameraID          int64
	Serving, Creating []string
}

func (a ActivitySnapshot) validate(cameraID int64) error {
	if a.CameraID != cameraID || a.Serving == nil || a.Creating == nil {
		return ErrRetentionPolicy
	}
	if len(a.Serving) > maxRetentionIDs-len(a.Creating) {
		return ErrRetentionLimit
	}
	return nil
}

// WithReaders adds scoped local readers without treating unknown external
// readers or writers as idle. Bound the copy even for a busy server.
func (a ActivitySnapshot) WithReaders(cameraID int64, readers iter.Seq[string]) (ActivitySnapshot, error) {
	return a.withLocal(cameraID, readers, false)
}

// WithWriters adds local outputs to explicitly complete external activity.
// An empty ID represents an anonymous output, never a usable partial snapshot.
func (a ActivitySnapshot) WithWriters(cameraID int64, writers iter.Seq[string]) (ActivitySnapshot, error) {
	return a.withLocal(cameraID, writers, true)
}

func (a ActivitySnapshot) withLocal(cameraID int64, ids iter.Seq[string], writing bool) (ActivitySnapshot, error) {
	if err := a.validate(cameraID); err != nil {
		return ActivitySnapshot{}, err
	}
	if ids == nil {
		return ActivitySnapshot{}, ErrRetentionPolicy
	}
	a.Serving = slices.Clone(a.Serving)
	a.Creating = slices.Clone(a.Creating)
	dst := &a.Serving
	if writing {
		dst = &a.Creating
	}
	for id := range ids {
		if id == "" {
			return ActivitySnapshot{}, ErrRetentionPolicy
		}
		if len(a.Serving)+len(a.Creating) >= maxRetentionIDs {
			return ActivitySnapshot{}, ErrRetentionLimit
		}
		*dst = append(*dst, id)
	}
	slices.Sort(*dst)
	return a, nil
}

// ActiveIDs combines both sets without modifying the source's slices.
func (a ActivitySnapshot) ActiveIDs(cameraID int64) ([]string, error) {
	if err := a.validate(cameraID); err != nil {
		return nil, err
	}
	active := make([]string, 0, len(a.Serving)+len(a.Creating))
	active = append(active, a.Serving...)
	active = append(active, a.Creating...)
	return active, nil
}

// RetentionCandidates previews one positive camera ID's direct children, oldest
// mtime first, then by ID. Both publication time and full-resolution mtime must
// precede AsOf-MaxAge. Only current Go recorder names qualify: the recorder
// writes anonymously and publishes completed clips atomically. Legacy names,
// nested files, links and empty files are excluded. Contents are not verified.
//
// Linux openat2 is required. Limits: 4096 root bytes, 100000 directory entries
// (including unrelated names), 1024 active IDs and 1024 results. Errors yield
// no partial list. This is not a filesystem snapshot or deletion authority:
// external writers must be accounted for by the caller, and files may change.
func RetentionCandidates(ctx context.Context, root string, cameraID int64, policy RetentionPolicy) ([]Metadata, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cameraID <= 0 || policy.AsOf.IsZero() || policy.MaxAge <= 0 || policy.ActiveIDs == nil {
		return nil, ErrRetentionPolicy
	}
	if len(root) > 4096 || len(policy.ActiveIDs) > maxRetentionIDs {
		return nil, ErrRetentionLimit
	}
	active := make(map[string]bool, len(policy.ActiveIDs))
	for _, id := range policy.ActiveIDs {
		if len(id) > 255 || !ValidID(id) {
			return nil, ErrRetentionPolicy
		}
		active[id] = true
	}
	path, err := scopedPath(root, root)
	if err != nil {
		return nil, err
	}
	d, err := openDirectory(path)
	if err != nil {
		return nil, err
	}
	defer d.close()
	cutoff := policy.AsOf.Add(-policy.MaxAge)
	var candidates []retentionCandidate
	remaining := maxRetentionEntries
	err = d.scanCamera(ctx, cameraID, func(dir directory, name string) error {
		if remaining == 0 {
			return ErrRetentionLimit
		}
		remaining--
		if active[name] || !publishedBefore(name, cutoff) {
			return nil
		}
		clip, err := dir.retentionFile(name)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if clip.modified.Before(cutoff) {
			if len(candidates) == maxRetentionIDs {
				return ErrRetentionLimit
			}
			candidates = append(candidates, clip)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(candidates, func(a, b retentionCandidate) int {
		if order := a.modified.Compare(b.modified); order != 0 {
			return order
		}
		return strings.Compare(a.ID, b.ID)
	})
	rows := make([]Metadata, len(candidates))
	for i, clip := range candidates {
		rows[i] = clip.Metadata
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return rows, nil
}

type retentionCandidate struct {
	Metadata
	modified time.Time
}

// Match recorder.recordGuarded's UTC stamp and crypto/rand.Text token, not
// playback's broader MP4 allowlist (which also accepts e.g. .part.mp4).
func publishedBefore(name string, cutoff time.Time) bool {
	const layout = "20060102T150405Z"
	if len(name) != len(layout)+1+26+4 || name[len(layout)] != '-' || !strings.HasSuffix(name, ".mp4") {
		return false
	}
	for _, c := range name[len(layout)+1 : len(name)-4] {
		if !(c >= 'A' && c <= 'Z' || c >= '2' && c <= '7') {
			return false
		}
	}
	stamp, err := time.Parse(layout, name[:len(layout)])
	return err == nil && stamp.Before(cutoff)
}
