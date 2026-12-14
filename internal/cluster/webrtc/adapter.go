// Package webrtc attaches an isolated WebRTC encoder to an existing ingest worker.
package webrtc

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/relay"
	"github.com/zerolink-m/zerohome-go/internal/media/vp8encoder"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// Encode matches vp8encoder.RunAV. The input supplies a nil audio sink for video only.
type Encode = func(context.Context, *ingest.Subscription, func([]byte, time.Duration) error, func([]byte) error) error

// Input is implemented by *httpapi.WebRTCEncoderInput. RunAV subscribes to
// exactly the bound generation and joins the encoder before returning.
type Input interface {
	RunAV(context.Context, Encode) error
}

// Bind must construct a fresh input using the supplied Producer unchanged
// (e.g. via NewWithLiveWebRTC), enforce viewer authorization and honor
// Producer.LeaseContext. It must not open a source or start the encoder.
type Bind func(relay.Producer) (Input, error)

type Adapter struct {
	nodeID     string
	camera     int64
	hub        *ingest.Hub
	generation ingest.Generation
	bind       Bind
	encode     Encode
	started    atomic.Bool
}

// New pins one trusted camera-to-hub authorization. Supply the generation
// returned by the source owner's Reset, never a request-selected generation.
// Rebuild for a fresh acquisition. The caller must provide OS isolation and
// resource limits for vp8encoder. Construction starts no work.
func New(nodeID string, camera int64, hub *ingest.Hub, generation uint64, bind Bind) (*Adapter, error) {
	if strings.TrimSpace(nodeID) == "" || camera <= 0 || hub == nil || bind == nil {
		return nil, errors.New("invalid cluster WebRTC configuration")
	}
	gen := hub.Generation()
	if generation == 0 || gen.ID != generation || gen.Ended == nil {
		return nil, ingest.ErrStaleProducer
	}
	return &Adapter{nodeID: nodeID, camera: camera, hub: hub, generation: gen, bind: bind, encode: vp8encoder.RunAV}, nil
}

// Run matches recording.Consumer. Pass the worker Start context or a
// cancellation-propagating child (as in recording.WithRecording), never a
// detached context. This consumes one subscription, not another ingest lease.
func (a *Adapter) Run(ctx context.Context, lease store.ClusterLease, hub *ingest.Hub) error {
	if ctx == nil || ctx.Done() == nil || hub == nil || hub != a.hub || lease.Function != "ingest" ||
		lease.ResourceID != a.camera || lease.OwnerNodeID != a.nodeID || lease.Generation <= 0 || strings.TrimSpace(lease.Holder) == "" {
		return store.ErrInvalidClusterLease
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	current, ok := worker.CurrentLease(ctx)
	if !ok || current != lease {
		return worker.ErrFenced
	}
	if hub.Generation() != a.generation {
		return ingest.ErrStaleProducer
	}
	if !a.started.CompareAndSwap(false, true) {
		return worker.ErrBusy
	}
	run, cancel := context.WithCancel(ctx)
	stopped := make(chan struct{})
	defer func() {
		cancel()
		<-stopped
	}()
	// Fence even a partially constructed binding if the source is reset.
	go func() {
		defer close(stopped)
		select {
		case <-a.generation.Ended:
			cancel()
		case <-run.Done():
		}
	}()
	input, err := a.bind(relay.Producer{LeaseContext: run, Lease: current, Hub: hub, Generation: a.generation.ID})
	if err != nil {
		return err
	}
	if input == nil {
		return errors.New("missing cluster WebRTC input")
	}
	if hub.Generation() != a.generation {
		return ingest.ErrStaleProducer
	}
	current, ok = worker.CurrentLease(run)
	lease.ExpiresAt = current.ExpiresAt // A renewal during binding changes only expiry.
	if !ok || current != lease {
		return worker.ErrFenced
	}
	return input.RunAV(run, a.encode)
}
