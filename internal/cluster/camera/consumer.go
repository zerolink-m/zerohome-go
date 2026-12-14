// Package camera shares one ingest worker between relay and WebRTC.
package camera

import (
	"context"
	"errors"
	"math"
	"net"
	"sync"
	"sync/atomic"

	"github.com/zerolink-m/zerohome-go/internal/cluster/recording"
	"github.com/zerolink-m/zerohome-go/internal/cluster/relay"
	"github.com/zerolink-m/zerohome-go/internal/cluster/webrtc"
	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// New returns a single-use primary for recording.WithRecording. Pass the
// trusted hub and generation from the source owner's Reset. Build a fresh
// consumer per acquisition; neither adapter owns the source or lease.
// Accept and Bind retain their respective transport and isolation contracts.
func New(nodeID string, camera int64, hub *ingest.Hub, generation uint64, secret string, accept relay.Accept, bind webrtc.Bind) (recording.Consumer, error) {
	if camera > math.MaxUint32 || accept == nil {
		return nil, errors.New("invalid camera relay configuration")
	}
	rtc, err := webrtc.New(nodeID, camera, hub, generation, bind)
	if err != nil {
		return nil, err
	}
	// Relay normally follows resets. Guard admission as well as canceling
	// on Ended: the relay loop can rebind before cancellation is scheduled.
	r, err := relay.New(nodeID, secret, func(ctx context.Context, id uint32) (net.Conn, error) {
		if hub.Generation().ID != generation {
			return nil, ingest.ErrStaleProducer
		}
		conn, err := accept(ctx, id)
		if err == nil && hub.Generation().ID != generation {
			// Run closes connections returned alongside an error.
			return conn, ingest.ErrStaleProducer
		}
		return conn, err
	})
	if err != nil {
		return nil, err
	}
	var started atomic.Bool
	return func(ctx context.Context, lease store.ClusterLease, h *ingest.Hub) error {
		if ctx == nil || ctx.Done() == nil || h != hub || lease.Function != "ingest" || lease.ResourceID != camera || lease.OwnerNodeID != nodeID {
			return store.ErrInvalidClusterLease
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if current, ok := worker.CurrentLease(ctx); !ok || current != lease {
			return worker.ErrFenced
		}
		gen := hub.Generation()
		if gen.ID != generation {
			return ingest.ErrStaleProducer
		}
		if !started.CompareAndSwap(false, true) {
			return worker.ErrBusy
		}

		run, cancel := context.WithCancel(ctx)
		var wg sync.WaitGroup
		var relayErr, rtcErr error
		wg.Go(func() {
			defer cancel()
			relayErr = r.Run(run, lease, hub)
		})
		wg.Go(func() {
			defer cancel()
			rtcErr = rtc.Run(run, lease, hub)
		})
		select {
		case <-gen.Ended:
		case <-run.Done():
		}
		cancel()
		wg.Wait()

		// Keep cleanup errors in stable adapter order, including joined
		// failures that also contain cancellation.
		if relayErr == run.Err() {
			relayErr = nil
		}
		if rtcErr == run.Err() {
			rtcErr = nil
		}
		if hub.Generation() != gen && ctx.Err() == nil && relayErr != ingest.ErrStaleProducer && rtcErr != ingest.ErrStaleProducer {
			return errors.Join(relayErr, rtcErr, ingest.ErrStaleProducer)
		}
		if relayErr == nil && rtcErr == nil {
			return ctx.Err()
		}
		return errors.Join(relayErr, rtcErr)
	}, nil
}
