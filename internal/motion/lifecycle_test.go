package motion

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

func TestSourceRestartsKeepSessionState(t *testing.T) {
	c := &fakeClock{now: epoch}
	s1 := sequence(frameAt(c, 0, time.Second, time.Second))
	s2 := sequence(frameAt(c, 1, 2*time.Second, 2*time.Second))
	s3 := sequence(frameAt(c, 2, 3*time.Second, 3*time.Second), frameAt(c, 3, 4*time.Second, 4*time.Second))
	cfg := setup(t, c, s1, s2, s3)
	cfg.RestartLimit = 3
	cfg.Cooldown = func() time.Duration { return 2 * time.Second }
	var inferred []byte
	cfg.Detector = detectorFunc(func(_ context.Context, f Frame) ([]Detection, error) {
		n := f.Pixels[0]
		inferred = append(inferred, n)
		return []Detection{box("person", 51*int64(n), 0, 0.75)}, nil
	})
	var writes []int64
	cfg.Store = persistFunc(func(_ context.Context, _ int64, d store.MotionDetection) (store.MotionWriteResult, error) {
		writes = append(writes, d.DetectedAt-epoch.Unix())
		return store.MotionWriteResult{EventID: 1}, nil
	})
	if err := Run(context.Background(), cameraID, cfg); !errors.Is(err, ErrSourceExhausted) {
		t.Fatal(err)
	}
	if !slices.Equal(inferred, []byte{0, 1, 3}) || !slices.Equal(writes, []int64{2, 4}) {
		t.Fatalf("inference = %v, writes = %v", inferred, writes)
	}
	if !slices.Equal(c.delays, []time.Duration{time.Second, time.Second, time.Second, 2 * time.Second, 4 * time.Second}) ||
		s1.closed != 1 || s2.closed != 1 || s3.closed != 1 {
		t.Fatalf("delays = %v, closes = %d/%d/%d", c.delays, s1.closed, s2.closed, s3.closed)
	}
}

func TestRetryBackoffResetsAndCaps(t *testing.T) {
	c := &fakeClock{now: epoch}
	empty := sequence()
	stale := sequence(func() Frame {
		return Frame{Width: 1000, Height: 1000, Estimated: true, CapturedAt: c.now.Add(-11 * time.Second)}
	})
	cfg := setup(t, c, empty, empty, stale)
	cfg.RestartLimit = 8
	if err := Run(context.Background(), cameraID, cfg); !errors.Is(err, ErrSourceExhausted) || !errors.Is(err, ErrSourceUnavailable) {
		t.Fatal(err)
	}
	var seconds []int
	for _, d := range c.delays {
		seconds = append(seconds, int(d/time.Second))
	}
	if !slices.Equal(seconds, []int{1, 2, 1, 2, 4, 8, 16, 30, 30, 30}) || empty.closed != 2 || stale.closed != 1 {
		t.Fatalf("delays = %v; closes = %d/%d", seconds, empty.closed, stale.closed)
	}
}

func TestEstimatedFrameAgeBoundary(t *testing.T) {
	c := &fakeClock{now: epoch}
	frame := func(id byte, age time.Duration, estimated bool) func() Frame {
		return func() Frame {
			return Frame{Width: 1000, Height: 1000, CapturedAt: c.now.Add(-age), Estimated: estimated, Pixels: []byte{id}}
		}
	}
	s := sequence(frame(0, 10*time.Second+time.Millisecond, true), frame(1, 10*time.Second, true), frame(2, 11*time.Second, false))
	cfg := setup(t, c, s)
	var inferred []byte
	cfg.Detector = detectorFunc(func(_ context.Context, frame Frame) ([]Detection, error) {
		inferred = append(inferred, frame.Pixels[0])
		return nil, nil
	})
	if err := Run(context.Background(), cameraID, cfg); !errors.Is(err, ErrSourceExhausted) || !slices.Equal(inferred, []byte{1, 2}) {
		t.Fatalf("error = %v, inference = %v", err, inferred)
	}
}

func TestCancellationAtDependencies(t *testing.T) {
	for _, stage := range []string{"open", "read", "detect", "OCR", "write", "backoff"} {
		t.Run(stage, func(t *testing.T) {
			c := &fakeClock{now: epoch}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			s := sequence(frameAt(c, 0, 0, 0), frameAt(c, 1, time.Second, time.Second))
			cfg := setup(t, c, s)
			cfg.LoadPreferences = func(context.Context, int64) ([]Preference, error) {
				return []Preference{{Car: true, Person: true, PlateOCR: true}}, nil
			}
			cfg.Detector = detectorFunc(func(callCtx context.Context, f Frame) ([]Detection, error) {
				x := int64(f.Pixels[0]) * 60
				if stage == "detect" && x > 0 {
					cancel()
					<-callCtx.Done()
				}
				return []Detection{box("car", x, 0, .75), box("person", x, 300, .75)}, nil
			})
			cfg.ReadPlate = func(callCtx context.Context, _ Frame, _ Box) (string, error) {
				if stage == "OCR" {
					cancel()
					<-callCtx.Done()
				}
				return "TEST123", nil
			}
			if stage == "write" {
				cfg.Store = persistFunc(func(callCtx context.Context, _ int64, d store.MotionDetection) (store.MotionWriteResult, error) {
					if d.ObjectType != "car" {
						t.Fatal("second write after cancellation")
					}
					cancel()
					<-callCtx.Done()
					return store.MotionWriteResult{EventID: 1}, nil
				})
			}
			switch stage {
			case "open":
				cfg.OpenFrames = func(callCtx context.Context, _ int64) (FrameSource, error) {
					cancel()
					<-callCtx.Done()
					return s, nil
				}
			case "read":
				s.next = func(callCtx context.Context) (Frame, error) {
					cancel()
					<-callCtx.Done()
					return Frame{Width: 1000, Height: 1000}, nil
				}
			case "backoff":
				s.next = func(context.Context) (Frame, error) { return Frame{}, ErrSourceUnavailable }
				cfg.RestartLimit = 2
				cfg.Clock = cancelClock{c, cancel}
			}
			if err := Run(ctx, cameraID, cfg); !errors.Is(err, context.Canceled) || s.closed != 1 {
				t.Fatalf("error = %v, closes = %d", err, s.closed)
			}
		})
	}
}

type cancelClock struct {
	*fakeClock
	cancel context.CancelFunc
}

func (c cancelClock) Sleep(ctx context.Context, _ time.Duration) error {
	c.cancel()
	<-ctx.Done()
	return ctx.Err()
}

func TestTrackerBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name string
		wait time.Duration
		next Detection
		want bool
	}{
		{"exact minimum age", 500 * time.Millisecond, box("person", 51, 0, .75), true},
		{"below minimum age", 499 * time.Millisecond, box("person", 51, 0, .75), false},
		{"exact movement threshold", time.Second, box("person", 30, 40, .75), false},
		{"exact expiry boundary", 2 * time.Second, box("person", 60, 0, .75), true},
		{"expired", 2*time.Second + time.Millisecond, box("person", 60, 0, .75), false},
		{"exact IoU threshold", time.Second, Detection{"person", Box{70, 0, 30, 200}, .75}, false},
		{"different type", time.Second, box("car", 60, 0, .75), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var tracks tracker
			first := box("person", 0, 0, .75)
			if tc.name == "exact IoU threshold" {
				first.Box.Width = 100 // intersection 30, union 100 (ignoring equal heights)
			}
			if moving := tracks.update([]Detection{first}, epoch); len(moving) != 0 {
				t.Fatal("first sighting reported as motion")
			}
			if moving := tracks.update([]Detection{tc.next}, epoch.Add(tc.wait)); (len(moving) != 0) != tc.want {
				t.Fatalf("moving = %+v, want motion = %v", moving, tc.want)
			}
		})
	}
}
