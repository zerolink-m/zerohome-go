package motion

import (
	"context"
	"errors"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/runtime"
	"github.com/zerolink-m/zerohome-go/internal/media/motionstore"
	"github.com/zerolink-m/zerohome-go/internal/motion"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// PhotoConfig selects exactly one caller-owned storage backend. The engine
// and optional plate reader have the same lifetime as the live factory.
type PhotoConfig struct {
	Local        *motionstore.Local
	S3           *motionstore.S3
	Engine       motion.YOLOEngine
	ReadPlate    func(context.Context, motion.Frame, motion.Box) (string, error)
	OnFrameError func(error)
	Cooldown     func() time.Duration
	MaxFrameAge  time.Duration
	RestartLimit int
}

// NewPhotoFactory binds live analysis to MySQL preferences and leased photo
// commits in the same store. Only pass trusted camera bindings and an engine
// dedicated to this factory. Construction neither activates a worker nor
// opens a source. Run in an isolated media worker via the cluster runtime.
func NewPhotoFactory(nodeID string, manager *motion.Manager, sources map[int64]PinnedSource, db store.Store, cfg PhotoConfig) (runtime.Factory, error) {
	if (cfg.Local == nil) == (cfg.S3 == nil) {
		return nil, errors.New("select exactly one motion photo store")
	}
	var write motion.FrameWriter
	var err error
	if cfg.Local != nil {
		write, err = LocalPhotoWriter(db, cfg.Local)
	} else {
		write, err = S3PhotoWriter(db, cfg.S3)
	}
	if err != nil {
		return nil, err
	}
	return NewLiveFactory(nodeID, manager, sources, LiveConfig{
		Engine: cfg.Engine, ReadPlate: cfg.ReadPlate, LoadPreferences: db.LoadMotionPreferences, WriteFrame: write,
		OnFrameError: cfg.OnFrameError, Cooldown: cfg.Cooldown, MaxFrameAge: cfg.MaxFrameAge, RestartLimit: cfg.RestartLimit,
	})
}
