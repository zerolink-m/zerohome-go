package recorder

import (
	"bytes"
	"context"
	"io"

	"github.com/zerolink-m/zerohome-go/internal/media/fmp4"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
)

// Rotation targets a fragment count, not a wall-clock duration. MaxBytes
// includes the initialization segment and may not exceed MaxInputBytes.
// All fields must be positive; MaxClips is capped at 1024 per call.
type Rotation struct {
	TargetFragments int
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
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if hub == nil || limits.TargetFragments <= 0 || limits.MaxBytes <= 0 || limits.MaxBytes > MaxInputBytes || limits.MaxClips <= 0 || limits.MaxClips > 1024 {
		return nil, ErrInput
	}
	if err := checkDestination(root, cameraID); err != nil {
		return nil, err
	}
	sub, ok := hub.SubscribeGeneration(generation)
	if !ok {
		return nil, ingest.ErrStaleProducer
	}
	defer sub.Close()
	return limits.consume(ctx, sub, func(clip []byte) (string, error) {
		return Record(ctx, root, cameraID, clip)
	})
}

func (r Rotation) consume(ctx context.Context, sub *ingest.Subscription, publish func([]byte) (string, error)) ([]string, error) {
	init, err := sub.Next(ctx)
	if err != nil {
		return nil, err
	}
	if len(init) >= r.MaxBytes || pairSize(bytes.NewReader(init), "ftyp", "moov", fmp4.MaxInitBytes) != len(init) {
		return nil, ErrInput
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
		if count > 0 && !nonSync && (count >= r.TargetFragments || len(fragment) > r.MaxBytes-len(clip)) {
			if err := flush(); err != nil || len(ids) == r.MaxClips {
				return ids, err
			}
		}
		if len(fragment) > r.MaxBytes-len(clip) {
			return ids, ErrInput
		}
		clip = append(clip, fragment...)
		count++
	}
}
