package httpapi

import (
	"context"
	"maps"
	"path/filepath"
	"strconv"
	"sync"

	"github.com/zerolink-m/zerohome-go/internal/media/recording"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// RecordingReaders belongs to one resolved MediaConfig. Share that config
// across handlers serving the same root. It cannot observe other processes
// or even handlers built from independently resolved configurations.
type RecordingReaders struct {
	root  string
	mu    sync.Mutex
	byDir map[string]map[string]int
}

// dir is the exact camera directory checked by authorizeRecordingDirectory.
func (r *RecordingReaders) begin(dir, name string) func() {
	r.mu.Lock()
	counts := r.byDir[dir]
	if counts == nil {
		counts = make(map[string]int)
		r.byDir[dir] = counts
	}
	counts[name]++
	r.mu.Unlock()
	return sync.OnceFunc(func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		counts[name]--
		if counts[name] == 0 {
			delete(counts, name)
		}
		if len(counts) == 0 {
			delete(r.byDir, dir)
		}
	})
}

// ActivitySource augments a preview source that explicitly covers ALL writers
// and every reader outside this tracker. Neither observation fences new reads.
func (r *RecordingReaders) ActivitySource(external store.RecordingActivitySource) store.RecordingActivitySource {
	return func(ctx context.Context, root string, cameraID int64) (recording.ActivitySnapshot, error) {
		var empty recording.ActivitySnapshot
		if err := ctx.Err(); err != nil {
			return empty, err
		}
		if r == nil || root == "" || root != r.root || cameraID <= 0 || external == nil {
			return empty, recording.ErrRetentionPolicy
		}
		a, err := external(ctx, root, cameraID)
		if err != nil {
			return empty, err
		}
		if err := ctx.Err(); err != nil {
			return empty, err
		}
		dir := filepath.Join(root, strconv.FormatInt(cameraID, 10))
		r.mu.Lock()
		defer r.mu.Unlock()
		return a.WithReaders(cameraID, maps.Keys(r.byDir[dir]))
	}
}
