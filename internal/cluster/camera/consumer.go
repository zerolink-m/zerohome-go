// Package camera shares one ingest worker across recording, relay and WebRTC.
package camera

import (
	"context"
	"errors"
	"math"
	"net"
	"sync/atomic"
	"time"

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
	b := &binding{Config: Config{Hub: hub, Secret: secret, Accept: accept, Bind: bind}}
	return b.consumer(nodeID, camera, generation)
}

func (b *binding) adapters(nodeID string, camera int64, generation uint64) ([]recording.Consumer, error) {
	if b.recordingOnly() {
		return nil, nil
	}
	hub := b.Hub
	if camera > math.MaxUint32 || b.Accept == nil {
		return nil, errors.New("invalid camera relay configuration")
	}
	rtc, err := webrtc.New(nodeID, camera, hub, generation, b.Bind)
	if err != nil {
		return nil, err
	}
	// Relay normally follows resets. Guard admission as well as canceling
	// on Ended: the relay loop can rebind before cancellation is scheduled.
	r, err := relay.New(nodeID, b.Secret, func(ctx context.Context, id uint32) (net.Conn, error) {
		if hub.Generation().ID != generation {
			return nil, ingest.ErrStaleProducer
		}
		conn, err := b.Accept(ctx, id)
		if err == nil && hub.Generation().ID != generation {
			// Run closes connections returned alongside an error.
			return conn, ingest.ErrStaleProducer
		}
		return conn, err
	})
	if err != nil {
		return nil, err
	}
	return []recording.Consumer{r.Run, rtc.Run}, nil
}

func (b *binding) consumer(nodeID string, camera int64, generation uint64) (recording.Consumer, error) {
	adapters, err := b.adapters(nodeID, camera, generation)
	if err != nil {
		return nil, err
	}
	hub := b.Hub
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

		return b.run(ctx, lease, gen, adapters)
	}, nil
}

func (b *binding) run(ctx context.Context, lease store.ClusterLease, gen ingest.Generation, adapters []recording.Consumer) error {
	hub := b.Hub
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	type result struct {
		index int
		err   error
	}
	results := make(chan result, len(adapters)+1)
	pending := 0
	start := func(task recording.Consumer) {
		index := pending
		pending++
		go func() {
			err := task(run, lease, hub)
			cancel()
			results <- result{index, err}
		}()
	}
	for _, adapter := range adapters {
		start(adapter)
	}
	var stopSource context.CancelFunc
	if b.Source != nil {
		// Forward cancellation explicitly below: revoke the generation
		// *before* waking source cleanup. CurrentLease still checks the
		// original worker watchdog, and admission uses the live run.
		sourceCtx, stop := context.WithCancel(context.WithoutCancel(run))
		stopSource = stop
		start(func(ctx context.Context, l store.ClusterLease, h *ingest.Hub) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			current, ok := worker.CurrentLease(ctx)
			l.ExpiresAt = current.ExpiresAt
			if !ok || current != l {
				return worker.ErrFenced
			}
			if h.Generation() != gen {
				return ingest.ErrStaleProducer
			}
			err := b.Source(sourceCtx, h, gen.ID)
			if err == sourceCtx.Err() {
				return nil
			}
			return err
		})
	}
	select {
	case <-gen.Ended:
	case <-run.Done():
	}
	cancel()
	stale := hub.Generation() != gen
	if b.Source != nil && !stale {
		// Revoke publishing before waiting, even for stalled cleanup.
		// Only this task owns Reset; generation-aware runners may have
		// already finished their generation on exit.
		hub.Reset(context.Canceled)
	}
	if stopSource != nil {
		stopSource()
	}
	var deadline <-chan time.Time
	if b.stopTimeout > 0 {
		timer := time.NewTimer(b.stopTimeout)
		defer timer.Stop()
		deadline = timer.C
	}
	// Preserve joined cleanup failures and stable adapter order.
	errs := make([]error, pending)
	for pending > 0 {
		select {
		case res := <-results:
			pending--
			if res.err != run.Err() {
				errs[res.index] = res.err
			}
		case <-deadline:
			b.fenced = true
			return errors.Join(append(errs, errors.New("camera stop unconfirmed"), context.DeadlineExceeded)...)
		}
	}
	err := errors.Join(errs...)
	if stale && ctx.Err() == nil && !errors.Is(err, ingest.ErrStaleProducer) {
		return errors.Join(err, ingest.ErrStaleProducer)
	}
	if err != nil {
		return err
	}
	return ctx.Err()
}
