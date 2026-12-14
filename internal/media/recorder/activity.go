package recorder

import (
	"path/filepath"
	"sync"

	"github.com/zerolink-m/zerohome-go/internal/media/recording"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type outputScope struct {
	root     string
	cameraID int64
}

// Track every recordGuarded call in this process, including independent
// workers for the same destination. Identity must not depend on a filename:
// there isn't one yet when the anonymous inode is opened.
type pendingOutput struct {
	scope outputScope
	name  string // protected by outputs.Mutex
}

var outputs = struct {
	sync.Mutex
	active map[outputScope]map[*pendingOutput]struct{}
}{active: make(map[outputScope]map[*pendingOutput]struct{})}

// Called only after cameraDirectory has validated the original path.
func beginOutput(root string, cameraID int64) *pendingOutput {
	scope := outputScope{filepath.Clean(root), cameraID}
	p := &pendingOutput{scope: scope}
	outputs.Lock()
	defer outputs.Unlock()
	if outputs.active[scope] == nil {
		outputs.active[scope] = make(map[*pendingOutput]struct{})
	}
	outputs.active[scope][p] = struct{}{}
	return p
}

func (p *pendingOutput) publishing(name string) {
	outputs.Lock()
	p.name = name
	outputs.Unlock()
}

func (p *pendingOutput) finish() {
	outputs.Lock()
	defer outputs.Unlock()
	active := outputs.active[p.scope]
	delete(active, p)
	if len(active) == 0 {
		delete(outputs.active, p.scope)
	}
}

// WithLocalWriters augments a complete external snapshot for the resolved
// operator root. An anonymous output makes the entire observation unavailable;
// it must not look like an idle camera. This is not a publication fence.
func WithLocalWriters(root string, cameraID int64, external recording.ActivitySnapshot) (recording.ActivitySnapshot, error) {
	resolved, err := store.ResolveRecordingRoot(root)
	if err != nil || resolved == "" || resolved != root || cameraID <= 0 {
		return recording.ActivitySnapshot{}, recording.ErrRetentionPolicy
	}
	outputs.Lock()
	defer outputs.Unlock()
	return external.WithWriters(cameraID, func(yield func(string) bool) {
		for p := range outputs.active[outputScope{root, cameraID}] {
			if !yield(p.name) {
				return
			}
		}
	})
}
