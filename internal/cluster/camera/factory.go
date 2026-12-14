package camera

import (
	"context"
	"math"
	"strings"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/recording"
	"github.com/zerolink-m/zerohome-go/internal/cluster/relay"
	"github.com/zerolink-m/zerohome-go/internal/cluster/runtime"
	"github.com/zerolink-m/zerohome-go/internal/cluster/webrtc"
	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/recorder"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// Source runs one trusted, caller-configured source (e.g. a closure over
// ingest.RunRTSPGeneration and an operator-approved URL). Publish only to
// the supplied generation; never Reset, restart, or acquire another lease.
// Honor cancellation and join all source work before returning.
type Source func(context.Context, *ingest.Hub, uint64) error

// Config binds one trusted camera. For recording only, set Record and Source
// and omit Secret, Accept and Bind together. Otherwise both adapters are
// required and must support successive acquisitions and New's isolation rules.
type Config struct {
	Hub    *ingest.Hub
	Secret string
	Accept relay.Accept
	Bind   webrtc.Bind
	Record bool
	// Source transfers exclusive hub ownership to this task. If nil, the
	// external owner must reset the hub before each acquisition as before.
	Source Source
}

func (c Config) recordingOnly() bool {
	return c.Record && c.Source != nil && c.Secret == "" && c.Accept == nil && c.Bind == nil
}

type binding struct {
	Config
	stopTimeout time.Duration
	// Serialized by recording's per-camera busy guard.
	lastGeneration uint64
	lastLease      int64
	fenced         bool
}

// NewFactory returns the single ingest factory for a node run. Construction
// starts no work. Allow room in the worker stop budget for both adapter/source
// and recorder cleanup. An unconfirmed stop fences further starts.
func NewFactory(nodeID, root string, configs map[int64]Config, limits recorder.Rotation, stopTimeout time.Duration) (runtime.Factory, error) {
	bindings := make(map[int64]*binding, len(configs))
	hubs := make(map[int64]*ingest.Hub, len(configs))
	enabled := make(map[int64]bool, len(configs))
	for id, cfg := range configs {
		adapters := strings.TrimSpace(cfg.Secret) != "" && cfg.Accept != nil && cfg.Bind != nil
		if id > math.MaxUint32 || (!adapters && !cfg.recordingOnly()) {
			return nil, recorder.ErrBinding
		}
		bindings[id] = &binding{Config: cfg, stopTimeout: stopTimeout}
		hubs[id], enabled[id] = cfg.Hub, cfg.Record
	}
	build := func(ctx context.Context, lease store.ClusterLease, hub *ingest.Hub, generation uint64) (recording.Consumer, uint64, error) {
		if current, ok := worker.CurrentLease(ctx); !ok || current != lease {
			return nil, 0, worker.ErrFenced
		}
		b := bindings[lease.ResourceID]
		if b.fenced {
			return nil, 0, recorder.ErrBusy
		}
		if b.Source != nil {
			if lease.Generation <= b.lastLease {
				return nil, 0, recorder.ErrBinding
			}
			b.lastLease = lease.Generation
			generation = hub.Reset(nil)
		} else if generation <= b.lastGeneration {
			return nil, 0, ingest.ErrStaleProducer
		}
		primary, err := b.consumer(nodeID, lease.ResourceID, generation)
		if err != nil {
			return nil, 0, err
		}
		// Consume the generation even if recorder admission subsequently fails.
		b.lastGeneration = generation
		return primary, generation, nil
	}
	return recording.WithGenerationFactory(build, nodeID, root, hubs, enabled, limits, stopTimeout)
}
