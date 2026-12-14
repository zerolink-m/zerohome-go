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

// Config binds one trusted camera to its transport and WebRTC input. Accept
// and Bind must support successive acquisitions and obey New's isolation rules.
type Config struct {
	Hub    *ingest.Hub
	Secret string
	Accept relay.Accept
	Bind   webrtc.Bind
	Record bool
}

// NewFactory returns the single ingest factory for a node run. The source
// owner must reset each configured hub before every acquisition, including
// when recording is disabled. Neither leases nor sources are acquired here.
func NewFactory(nodeID, root string, configs map[int64]Config, limits recorder.Rotation, stopTimeout time.Duration) (runtime.Factory, error) {
	type binding struct {
		Config
		lastGeneration uint64 // serialized by recording's per-camera busy guard
	}
	bindings := make(map[int64]*binding, len(configs))
	hubs := make(map[int64]*ingest.Hub, len(configs))
	enabled := make(map[int64]bool, len(configs))
	for id, cfg := range configs {
		if id > math.MaxUint32 || strings.TrimSpace(cfg.Secret) == "" || cfg.Accept == nil || cfg.Bind == nil {
			return nil, recorder.ErrBinding
		}
		bindings[id] = &binding{Config: cfg}
		hubs[id], enabled[id] = cfg.Hub, cfg.Record
	}
	build := func(ctx context.Context, lease store.ClusterLease, hub *ingest.Hub, generation uint64) (recording.Consumer, error) {
		if current, ok := worker.CurrentLease(ctx); !ok || current != lease {
			return nil, worker.ErrFenced
		}
		b := bindings[lease.ResourceID]
		if generation <= b.lastGeneration {
			return nil, ingest.ErrStaleProducer
		}
		primary, err := New(nodeID, lease.ResourceID, hub, generation, b.Secret, b.Accept, b.Bind)
		if err != nil {
			return nil, err
		}
		// Consume the generation even if recorder admission subsequently fails.
		b.lastGeneration = generation
		return primary, nil
	}
	return recording.WithRecordingFactory(build, nodeID, root, hubs, enabled, limits, stopTimeout)
}
