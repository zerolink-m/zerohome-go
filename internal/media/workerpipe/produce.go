package workerpipe

import (
	"context"
	"errors"
	"os"
	"sync"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/hls"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/stagingpipe"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const (
	startupTimeout  = 20 * time.Second
	progressTimeout = 10 * time.Second
	writeTimeout    = 2 * time.Second
)

var ErrEnded = errors.New("media worker: generation or HLS process ended")

// Check each underlying write (including the header and separate payloads).
// Reset leaves queued fragments readable and cancellation alone is asynchronous.
type livePipe struct {
	stagingpipe.WritePipe
	sub  *ingest.Subscription
	ctx  context.Context
	done <-chan struct{}
}

func (p *livePipe) Write(b []byte) (int, error) {
	if err := p.ctx.Err(); err != nil {
		return 0, err
	}
	select {
	case <-p.done:
		return 0, ErrEnded
	default:
	}
	if p.sub.Err() != nil {
		return 0, ErrEnded
	}
	return p.WritePipe.Write(b)
}

// Produce takes ownership of an exclusive, deadline-capable anonymous pipe
// writer. The trusted caller must pin id and the exact DB source to this hub
// generation, own ingest and stop it on return. No source is resolved or dialed
// here. Each call owns one local HLS process; every return is terminal.
func Produce(parent context.Context, out *os.File, id int64, src store.CameraStreamSource, hub *ingest.Hub, generation uint64) error {
	if out == nil {
		return stagingpipe.ErrOptions
	}
	closeOutput := sync.OnceFunc(func() { _ = out.Close() })
	defer closeOutput()
	if hub == nil {
		return stagingpipe.ErrOptions
	}
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	pipe := &livePipe{WritePipe: out, ctx: ctx}
	writer, err := NewPipeWriter(ctx, pipe, writeTimeout, id, src)
	if err != nil {
		return err
	}
	source := hub.Generation()
	if source.ID != generation {
		return ingest.ErrStaleProducer
	}
	sub, ok := hub.SubscribeGeneration(generation)
	if !ok {
		return ingest.ErrStaleProducer
	}
	defer sub.Close()
	pipe.sub = sub
	timeline, err := hls.New(stagingpipe.MaxAssets, 5)
	if err != nil {
		return err
	}
	process, err := hls.StartProcessGeneration(ctx, timeline, hub, generation, hls.ProcessOptions{
		ReadyTimeout: startupTimeout, StallTimeout: progressTimeout,
	})
	if err != nil {
		return err
	}
	pipe.done = process.Done()
	var wg sync.WaitGroup
	wg.Go(func() {
		select {
		case <-source.Ended:
		case <-process.Done():
		case <-ctx.Done():
		}
		cancel(ErrEnded) // interrupt even a blocked pipe write
	})
	mp4 := make(chan stagingpipe.Record)
	wg.Go(func() {
		kind := stagingpipe.Init
		for {
			data, err := sub.Next(ctx)
			if err != nil || sub.Err() != nil {
				cancel(ErrEnded)
				return
			}
			select {
			case mp4 <- stagingpipe.Record{Kind: kind, MP4: data}:
				kind = stagingpipe.Fragment
			case <-ctx.Done():
				return
			}
		}
	})
	err = forward(ctx, writer, mp4, process)
	cancel(err)
	// Signal EOF before waiting for child reaping and scratch removal.
	closeOutput()
	wg.Wait()
	cause := context.Cause(ctx)
	// Never propagate a hub reset reason (it may contain source details).
	// A joined cleanup error is not an ordinary cancellation.
	if err := process.Wait(); err != context.Canceled && err != context.DeadlineExceeded && cause != ErrEnded {
		return errors.Join(cause, ErrEnded)
	}
	return cause
}

func forward(ctx context.Context, writer *stagingpipe.PipeWriter, mp4 <-chan stagingpipe.Record, process *hls.Process) error {
	poll := time.NewTicker(100 * time.Millisecond)
	defer poll.Stop()
	startup := time.Now().Add(startupTimeout)
	var fragment, snapshot time.Time
	var next uint64
	check := func() error {
		now := time.Now()
		switch {
		case snapshot.IsZero():
			if !now.Before(startup) {
				return stagingpipe.ErrReadyTimeout
			}
		case now.Sub(fragment) >= progressTimeout:
			return stagingpipe.ErrFragmentStall
		case now.Sub(snapshot) >= progressTimeout:
			return stagingpipe.ErrHLSStall
		}
		return ctx.Err()
	}
	for {
		if err := check(); err != nil {
			return err
		}
		var rec stagingpipe.Record
		select {
		case <-ctx.Done():
			return ctx.Err()
		case rec = <-mp4:
		case <-poll.C:
			if fragment.IsZero() {
				continue
			}
			snap, following, err := stagingpipe.CollectSnapshot(process.Playlist(), next, process.OpenSegment)
			if err != nil {
				return err
			}
			if snap == nil {
				continue
			}
			next = following
			rec = stagingpipe.Record{Kind: stagingpipe.HLS, Snapshot: snap}
		}
		if err := writer.Write(rec); err != nil {
			return err
		}
		if err := check(); err != nil {
			return err
		}
		switch rec.Kind {
		case stagingpipe.Fragment:
			fragment = time.Now()
		case stagingpipe.HLS:
			if snapshot.IsZero() {
				fragment = time.Now() // both progress clocks begin at readiness
			}
			snapshot = time.Now()
		}
	}
}
