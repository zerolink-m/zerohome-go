package motion

import (
	"context"
	"errors"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/runtime"
	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/motionframes"
	session "github.com/zerolink-m/zerohome-go/internal/motion"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// PinnedSource is a trusted camera binding. Generation zero is an exact ID,
// not a request to follow the current producer.
type PinnedSource struct {
	Hub        *ingest.Hub
	Generation uint64
}

// LiveConfig dependencies are shared across cameras. LoadPreferences must
// return only currently authorized filters (empty for ineligible cameras).
// WriteFrame must recheck authorization and the lease at commit, as in
// LocalPhotoWriter. ReadPlate is optional.
type LiveConfig struct {
	Engine          session.YOLOEngine
	LoadPreferences func(context.Context, int64) ([]session.Preference, error)
	WriteFrame      session.FrameWriter
	ReadPlate       func(context.Context, session.Frame, session.Box) (string, error)
	OnFrameError    func(error)
	Cooldown        func() time.Duration
	MaxFrameAge     time.Duration
	RestartLimit    int
}

// NewLiveFactory snapshots trusted bindings without subscribing or running
// inference. Use one factory per caller-owned engine so all cameras serialize
// access to its buffers. Run only in an isolated media worker.
func NewLiveFactory(nodeID string, manager *session.Manager, sources map[int64]PinnedSource, live LiveConfig) (runtime.Factory, error) {
	if live.WriteFrame == nil {
		return nil, errors.New("missing motion frame writer")
	}
	detector, err := session.NewYOLODetector(live.Engine)
	if err != nil {
		return nil, err
	}
	cameras := make(map[int64]session.Config, len(sources))
	for id, source := range sources {
		if source.Hub == nil {
			return nil, errors.New("missing motion hub")
		}
		// A reset or lost grant can race inference or OCR on a borrowed frame.
		check := func(ctx context.Context) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if lease, ok := worker.CurrentLease(ctx); !ok || lease.Function != "motion" || lease.ResourceID != id {
				return worker.ErrFenced
			}
			if source.Hub.Generation().ID != source.Generation {
				return session.ErrSourceUnavailable
			}
			return nil
		}
		cfg := session.Config{
			Detector: detector, LoadPreferences: live.LoadPreferences,
			OnFrameError: live.OnFrameError, Cooldown: live.Cooldown,
			MaxFrameAge: live.MaxFrameAge, RestartLimit: live.RestartLimit,
			OpenFrames: func(ctx context.Context, _ int64) (session.FrameSource, error) {
				if err := check(ctx); err != nil {
					return nil, err
				}
				return motionframes.Open(ctx, source.Hub, source.Generation)
			},
			WriteFrame: func(ctx context.Context, cameraID int64, d store.MotionDetection, f session.Frame) (store.MotionWriteResult, error) {
				if err := check(ctx); err != nil {
					return store.MotionWriteResult{}, err
				}
				return live.WriteFrame(ctx, cameraID, d, f)
			},
		}
		if live.ReadPlate != nil {
			cfg.ReadPlate = func(ctx context.Context, f session.Frame, box session.Box) (string, error) {
				if err := check(ctx); err != nil {
					return "", err
				}
				return live.ReadPlate(ctx, f, box)
			}
		}
		cameras[id] = cfg
	}
	return NewFactory(nodeID, manager, cameras)
}
