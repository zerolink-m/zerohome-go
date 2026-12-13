package motion

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

func TestTrackerDisappearance(t *testing.T) {
	var tracks tracker
	tracks.update([]Detection{box("person", 0, 0, .5)}, epoch)
	if got := tracks.update([]Detection{box("person", 65, 0, .75)}, epoch.Add(time.Second)); len(got) != 1 {
		t.Fatalf("initial motion = %+v", got)
	}
	// Same location but a different class must neither inherit nor report motion.
	if got := tracks.update([]Detection{box("car", 65, 0, 1)}, epoch.Add(1500*time.Millisecond)); len(got) != 0 || len(tracks) != 2 || tracks[0].visible {
		t.Fatalf("moving = %+v, tracks = %+v", got, tracks)
	}
	tracks.update(nil, epoch.Add(2*time.Second))
	got := tracks.update([]Detection{box("person", 70, 0, 1)}, epoch.Add(3*time.Second))
	if len(got) != 1 || got[0].kind != "person" || got[0].count != 3 || got[0].averageConfidence() != .75 {
		t.Fatalf("reappearance at exact expiry = %+v", got)
	}
	tracks.update(nil, epoch.Add(5*time.Second+time.Millisecond))
	if len(tracks) != 0 {
		t.Fatalf("expired tracks = %+v", tracks)
	}
	if got := tracks.update([]Detection{box("person", 130, 0, 1)}, epoch.Add(6*time.Second)); len(got) != 0 {
		t.Fatalf("new sighting inherited motion: %+v", got)
	}
}

func TestTrackerBoundedWithFrozenCaptureTime(t *testing.T) {
	var tracks tracker
	batch := make([]Detection, maxFrameDetections+1)
	for n := 0; n < maxTracks/maxFrameDetections; n++ {
		for i := range batch {
			batch[i] = box("dog", int64(n*300), 0, .5)
		}
		tracks.update(batch, epoch)
		if len(tracks) != (n+1)*maxFrameDetections {
			t.Fatalf("batch %d: %d tracks", n, len(tracks))
		}
	}
	// The oldest track wins an IoU tie even if a new class arrives first.
	got := tracks.update([]Detection{box("cat", 0, 0, 1), box("dog", 0, 60, 1)}, epoch.Add(time.Second))
	if len(tracks) != maxTracks || len(got) != 1 || !tracks[0].visible || got[0].averageConfidence() != .75 || tracks[len(tracks)-1].kind != "cat" {
		t.Fatalf("tracks = %d, moving = %+v", len(tracks), got)
	}
}

func TestSessionThresholdAndBurstCooldown(t *testing.T) {
	clock := &fakeClock{now: epoch}
	var steps []func() Frame
	for i := byte(0); i < 8; i++ {
		// Six frames arrive together, then one just inside cooldown and one
		// exactly at its end. Capture time advances independently throughout.
		wall := time.Duration(0)
		if i == 6 {
			wall = time.Second - time.Nanosecond
		} else if i == 7 {
			wall = time.Second
		}
		steps = append(steps, frameAt(clock, i, wall, (time.Duration(i)-7)*time.Second))
	}
	cfg := setup(t, clock, sequence(steps...))
	cfg.LoadPreferences = func(context.Context, int64) ([]Preference, error) {
		return []Preference{{Cat: true, MinConfidence: .8}}, nil
	}
	cfg.Cooldown = func() time.Duration { return time.Second }
	var inferred []byte
	cfg.Detector = detectorFunc(func(_ context.Context, f Frame) ([]Detection, error) {
		i := f.Pixels[0]
		inferred = append(inferred, i)
		// First crosses 50px on the sixth sample, where naive sum/6 < .8.
		return []Detection{box("cat", 0, int64(i)*11, .8)}, nil
	})
	var writes []int64
	cfg.Store = persistFunc(func(_ context.Context, _ int64, d store.MotionDetection) (store.MotionWriteResult, error) {
		writes = append(writes, d.DetectedAt-epoch.Unix())
		return store.MotionWriteResult{EventID: 1}, nil
	})
	if err := Run(context.Background(), cameraID, cfg); !errors.Is(err, ErrSourceExhausted) {
		t.Fatal(err)
	}
	if !slices.Equal(inferred, []byte{0, 1, 2, 3, 4, 5, 7}) || !slices.Equal(writes, []int64{-2, 0}) {
		t.Fatalf("inferred = %v, writes = %v", inferred, writes)
	}
}
