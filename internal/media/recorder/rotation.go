package recorder

import (
	"bytes"
	"context"
	"io"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/fmp4"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
)

// Rotation requires exactly one positive target; leave the other zero.
// TargetDuration measures video decode time, independent of delivery speed.
// It requires a video track with a positive timescale and strictly increasing
// tfdt timestamps in each retained fragment. MaxBytes includes initialization
// and must be in [1, MaxInputBytes]; MaxClips must be in [1, 1024].
type Rotation struct {
	TargetFragments int
	TargetDuration  time.Duration
	MaxBytes        int
	MaxClips        int
}

// RecordGeneration subscribes to one generation of the caller-designated
// camera hub, including GOP replay. The caller must bind hub to cameraID and
// supply the same trusted, stable directory tree as Record. Use a context
// deadline to bound waits for media. No source is started or restarted.
//
// After skipping leading non-sync fragments, rotate before the next sync
// fragment at or beyond the target, or earlier to fit MaxBytes. Sync uses
// the same sample flag convention as Record. Fail rather than split or drop
// an oversized GOP. A clean EOF or mfra flushes the last clip; cancellation,
// overflow, changed init and producer errors discard pending bytes. Completed
// basenames are returned even on error. Reaching MaxClips stops this call;
// subsequent calls replay the hub's current GOP, not a continuation cursor.
func RecordGeneration(ctx context.Context, root string, cameraID int64, hub *ingest.Hub, generation uint64, limits Rotation) ([]string, error) {
	sub, err := limits.subscribe(ctx, root, cameraID, hub, generation)
	if err != nil {
		return nil, err
	}
	defer sub.Close()
	return limits.consume(ctx, sub, func(clip []byte) (string, error) {
		return Record(ctx, root, cameraID, clip)
	})
}

func (limits Rotation) valid() bool {
	countMode := limits.TargetFragments > 0 && limits.TargetDuration == 0
	durationMode := limits.TargetDuration > 0 && limits.TargetFragments == 0
	return (countMode || durationMode) && limits.MaxBytes > 0 && limits.MaxBytes <= MaxInputBytes && limits.MaxClips > 0 && limits.MaxClips <= 1024
}

func (limits Rotation) subscribe(ctx context.Context, root string, cameraID int64, hub *ingest.Hub, generation uint64) (*ingest.Subscription, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if hub == nil || !limits.valid() {
		return nil, ErrInput
	}
	if err := checkDestination(root, cameraID); err != nil {
		return nil, err
	}
	sub, ok := hub.SubscribeGeneration(generation)
	if !ok {
		return nil, ingest.ErrStaleProducer
	}
	return sub, nil
}

func (r Rotation) consume(ctx context.Context, sub *ingest.Subscription, publish func([]byte) (string, error)) ([]string, error) {
	init, err := sub.Next(ctx)
	if err != nil {
		return nil, err
	}
	if len(init) >= r.MaxBytes || pairSize(bytes.NewReader(init), "ftyp", "moov", fmp4.MaxInitBytes) != len(init) {
		return nil, ErrInput
	}
	var clock videoClock
	if r.TargetDuration > 0 {
		clock, err = readVideoClock(init)
		if err != nil {
			return nil, err
		}
	}
	// Reuse a single clip across synchronous remuxes. The Hub independently
	// bounds its subscriber queue and disconnects us if publication falls behind.
	clip := init
	count := 0
	var ids []string
	flush := func() error {
		if count == 0 {
			return ErrInput
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		id, err := publish(clip)
		if err != nil {
			return err
		}
		ids = append(ids, id)
		clip = clip[:len(init)]
		count = 0
		return nil
	}
	for {
		fragment, err := sub.Next(ctx)
		if err != nil && err != io.EOF {
			return ids, err
		}
		if err == io.EOF || isTrailer(fragment) {
			// The original mfra indexes offsets in the unsplit stream.
			err = flush()
			return ids, err
		}
		if len(fragment) == 0 || pairSize(bytes.NewReader(fragment), "moof", "mdat", fmp4.MaxFragmentBytes) != len(fragment) {
			return ids, ErrInput
		}
		nonSync := fmp4.StartsWithNonSync(fragment)
		if count == 0 && nonSync {
			continue
		}
		reached := count >= r.TargetFragments
		if r.TargetDuration > 0 {
			stamp, err := clock.decodeTime(fragment)
			if err != nil || (count > 0 && stamp <= clock.last) {
				return ids, ErrInput
			}
			clock.last = stamp
			reached = count > 0 && clock.reached(r.TargetDuration)
		}
		if count > 0 && !nonSync && (reached || len(fragment) > r.MaxBytes-len(clip)) {
			if err := flush(); err != nil || len(ids) == r.MaxClips {
				return ids, err
			}
		}
		if len(fragment) > r.MaxBytes-len(clip) {
			return ids, ErrInput
		}
		if count == 0 {
			clock.start = clock.last
		}
		clip = append(clip, fragment...)
		count++
	}
}
