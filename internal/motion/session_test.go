package motion

import (
	"context"
	"errors"
	"io"
	"slices"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ Store = store.Store{}

func TestPreferenceFloatBoundary(t *testing.T) {
	s := session{prefs: []Preference{{Car: true, PlateOCR: true, MinConfidence: float64(float32(.6)), MinObjectSize: float64(float32(.1))}}}
	d := Detection{ObjectType: "car", Confidence: .6, Box: Box{Width: 10, Height: 10}}
	if len(s.filter(Frame{Width: 100, Height: 10}, []Detection{d}, 1000)) != 1 {
		t.Fatal("discarded detection at stored FLOAT thresholds")
	}
	if match, ocr := s.match("car", .6, .1); !match || !ocr {
		t.Fatal("missed event at stored FLOAT thresholds")
	}
	if match, ocr := s.match("car", .59999, .1); match || ocr {
		t.Fatal("matched below stored threshold")
	}
}

var epoch = time.Unix(1_700_000_000, 0)

const cameraID = 42

type fakeClock struct {
	now    time.Time
	delays []time.Duration
}

func (c *fakeClock) Now() time.Time { return c.now }
func (c *fakeClock) Sleep(ctx context.Context, d time.Duration) error {
	c.delays = append(c.delays, d)
	c.now = c.now.Add(d)
	return ctx.Err()
}

type source struct {
	next   func(context.Context) (Frame, error)
	closed int
}

func (s *source) Next(ctx context.Context) (Frame, error) { return s.next(ctx) }
func (s *source) Close()                                  { s.closed++ }

type detectorFunc func(context.Context, Frame) ([]Detection, error)

func (f detectorFunc) Detect(ctx context.Context, frame Frame) ([]Detection, error) {
	return f(ctx, frame)
}

type persistFunc func(context.Context, int64, store.MotionDetection) (store.MotionWriteResult, error)

func (f persistFunc) PersistMotionDetection(ctx context.Context, id int64, d store.MotionDetection) (store.MotionWriteResult, error) {
	return f(ctx, id, d)
}

func box(kind string, x, y int64, confidence float64) Detection {
	return Detection{kind, Box{x, y, 200, 200}, confidence}
}

func sequence(steps ...func() Frame) *source {
	return &source{next: func(context.Context) (Frame, error) {
		if len(steps) == 0 {
			return Frame{}, io.EOF
		}
		f := steps[0]()
		steps = steps[1:]
		return f, nil
	}}
}

func frameAt(c *fakeClock, n byte, wall, capture time.Duration) func() Frame {
	return func() Frame {
		c.now = epoch.Add(wall)
		return Frame{Width: 1000, Height: 1000, Pixels: []byte{n}, CapturedAt: epoch.Add(capture)}
	}
}

func setup(t *testing.T, c *fakeClock, sources ...*source) Config {
	t.Helper()
	return Config{
		Clock: c, RestartLimit: 1,
		OpenFrames: func(_ context.Context, id int64) (FrameSource, error) {
			if id != cameraID {
				t.Fatalf("source camera ID = %d", id)
			}
			if len(sources) == 0 {
				return nil, ErrSourceUnavailable
			}
			s := sources[0]
			sources = sources[1:]
			return s, nil
		},
		LoadPreferences: func(_ context.Context, id int64) ([]Preference, error) {
			if id != cameraID {
				t.Fatalf("preference camera ID = %d", id)
			}
			return []Preference{{Person: true, Car: true, MinConfidence: 0.5, MinObjectSize: 0.02}}, nil
		},
		Detector: detectorFunc(func(context.Context, Frame) ([]Detection, error) {
			t.Fatal("unexpected detection")
			return nil, nil
		}),
		Store: persistFunc(func(context.Context, int64, store.MotionDetection) (store.MotionWriteResult, error) {
			t.Fatal("unexpected persistence")
			return store.MotionWriteResult{}, nil
		}),
	}
}

func TestSessionCommitCooldown(t *testing.T) {
	for _, delay := range []time.Duration{0, time.Second} {
		t.Run(delay.String(), func(t *testing.T) {
			c := &fakeClock{now: epoch}
			// Capture timestamps are independent of session time. The first
			// persistence operation advances the clock before commit returns.
			s := sequence(frameAt(c, 0, 0, -time.Second), frameAt(c, 1, time.Second, -500*time.Millisecond),
				frameAt(c, 2, 2200*time.Millisecond, 0), frameAt(c, 3, 2500*time.Millisecond, 500*time.Millisecond))
			cfg := setup(t, c, s)
			cfg.Cooldown = func() time.Duration { return delay }
			var inferred []byte
			cfg.Detector = detectorFunc(func(_ context.Context, f Frame) ([]Detection, error) {
				n := f.Pixels[0]
				inferred = append(inferred, n)
				x := int64(n) * 51
				return []Detection{box("person", 10+x, 15, 0.5+float64(n)*0.125), box("person", 10+x, 300, 0.75)}, nil
			})
			var writes []store.MotionDetection
			cfg.Store = persistFunc(func(_ context.Context, id int64, d store.MotionDetection) (store.MotionWriteResult, error) {
				if id != cameraID {
					t.Fatalf("persist camera ID = %d", id)
				}
				writes = append(writes, d)
				if len(writes) == 1 {
					c.now = c.now.Add(500 * time.Millisecond)
				}
				return store.MotionWriteResult{EventID: int64(len(writes))}, nil // commit even without a notification job
			})
			if err := Run(context.Background(), cameraID, cfg); !errors.Is(err, ErrSourceExhausted) {
				t.Fatal(err)
			}
			first := store.MotionDetection{DetectedAt: epoch.Unix() - 1, ObjectType: "person", Confidence: 0.5625,
				ObjectSize: 0.04, X: 61, Y: 15, Width: 200, Height: 200}
			if len(writes) == 0 || writes[0] != first || s.closed != 1 {
				t.Fatalf("writes = %+v, closes = %d", writes, s.closed)
			}
			if delay == 0 {
				if !slices.Equal(inferred, []byte{0, 1, 2, 3}) || len(writes) != 6 || writes[1].Y != 300 {
					t.Fatalf("inference = %v, writes = %+v", inferred, writes)
				}
			} else if !slices.Equal(inferred, []byte{0, 1, 3}) || len(writes) != 2 || writes[1].Confidence != 2.0/3 || writes[1].X != 163 {
				t.Fatalf("inference = %v, writes = %+v", inferred, writes)
			}
		})
	}
}

func TestNoCommitDoesNotStartCooldown(t *testing.T) {
	c := &fakeClock{now: epoch}
	s := sequence(frameAt(c, 0, 0, 0), frameAt(c, 1, time.Second, time.Second), frameAt(c, 2, 2*time.Second, 2*time.Second))
	cfg := setup(t, c, s)
	cfg.Cooldown = func() time.Duration { return time.Minute }
	cfg.Detector = detectorFunc(func(_ context.Context, f Frame) ([]Detection, error) {
		x := int64(f.Pixels[0]) * 60
		return []Detection{box("person", x, 0, 0.75), box("person", x, 250, 0.75), box("car", x, 500, 0.75)}, nil
	})
	var frameErrors []error
	cfg.OnFrameError = func(err error) { frameErrors = append(frameErrors, err) }
	var ys []int64
	cfg.WriteFrame = func(_ context.Context, _ int64, d store.MotionDetection, f Frame) (store.MotionWriteResult, error) {
		if f.CapturedAt.Unix() != d.DetectedAt || f.Pixels[0] != byte(d.X/60) {
			t.Fatalf("wrong event frame: %v, %v", f, d)
		}
		ys = append(ys, d.Y)
		switch len(ys) {
		case 1:
			return store.MotionWriteResult{}, store.ErrMotionWriteDB
		case 2, 3:
			return store.MotionWriteResult{}, nil // transactional recheck found no matching preference
		default:
			return store.MotionWriteResult{EventID: 1}, ErrPhotoFinalizeFence // committed: start cooldown
		}
	}
	if cfg.Validate(cameraID) == nil {
		t.Fatal("accepted two persistence paths")
	}
	cfg.Store = nil
	if err := Run(context.Background(), cameraID, cfg); !errors.Is(err, ErrSourceExhausted) {
		t.Fatal(err)
	}
	if !slices.Equal(ys, []int64{0, 250, 500, 0}) || !slices.Equal(frameErrors, []error{store.ErrMotionWriteDB, ErrPhotoFinalizeFence}) {
		t.Fatalf("writes = %v, errors = %v", ys, frameErrors)
	}
}

func TestSessionEligibility(t *testing.T) {
	t.Run("ineligible before opening", func(t *testing.T) {
		cfg := setup(t, &fakeClock{now: epoch})
		cfg.LoadPreferences = func(context.Context, int64) ([]Preference, error) { return nil, nil }
		cfg.OpenFrames = func(context.Context, int64) (FrameSource, error) {
			t.Fatal("opened an ineligible camera")
			return nil, nil
		}
		if err := Run(context.Background(), cameraID, cfg); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("refresh at five seconds before cooldown", func(t *testing.T) {
		c := &fakeClock{now: epoch}
		s := sequence(frameAt(c, 0, 0, 0), frameAt(c, 1, time.Second, time.Second),
			frameAt(c, 2, 4999*time.Millisecond, 2*time.Second), frameAt(c, 3, 5*time.Second, 3*time.Second))
		cfg := setup(t, c, s)
		cfg.Cooldown = func() time.Duration { return time.Minute }
		var reads []time.Time
		cfg.LoadPreferences = func(context.Context, int64) ([]Preference, error) {
			reads = append(reads, c.now)
			if len(reads) == 1 {
				return []Preference{{Person: true}}, nil
			}
			return nil, nil
		}
		cfg.Detector = detectorFunc(func(_ context.Context, f Frame) ([]Detection, error) {
			if f.Pixels[0] > 1 {
				t.Fatal("inference after cooldown/eligibility loss")
			}
			return []Detection{box("person", int64(f.Pixels[0])*60, 0, 0.75)}, nil
		})
		cfg.Store = persistFunc(func(context.Context, int64, store.MotionDetection) (store.MotionWriteResult, error) {
			return store.MotionWriteResult{EventID: 1}, nil
		})
		if err := Run(context.Background(), cameraID, cfg); err != nil || s.closed != 1 || !slices.Equal(reads, []time.Time{epoch, epoch.Add(5 * time.Second)}) {
			t.Fatalf("error = %v, closes = %d, reads = %v", err, s.closed, reads)
		}
	})
	t.Run("ineligible at transaction stops immediately", func(t *testing.T) {
		c := &fakeClock{now: epoch}
		s := sequence(frameAt(c, 0, 0, 0), frameAt(c, 1, time.Second, time.Second), func() Frame {
			t.Fatal("read after loss of write eligibility")
			return Frame{}
		})
		cfg := setup(t, c, s)
		cfg.Detector = detectorFunc(func(_ context.Context, f Frame) ([]Detection, error) {
			return []Detection{box("person", int64(f.Pixels[0])*60, 0, 0.75)}, nil
		})
		writes := 0
		cfg.Store = persistFunc(func(context.Context, int64, store.MotionDetection) (store.MotionWriteResult, error) {
			writes++
			return store.MotionWriteResult{}, store.ErrMotionCameraIneligible
		})
		if err := Run(context.Background(), cameraID, cfg); err != nil || writes != 1 || s.closed != 1 {
			t.Fatalf("error = %v, writes = %d, closes = %d", err, writes, s.closed)
		}
	})
}

func TestPreferenceFiltersAndOCR(t *testing.T) {
	c := &fakeClock{now: epoch}
	s := sequence(frameAt(c, 0, 0, 0), frameAt(c, 1, time.Second, time.Second))
	cfg := setup(t, c, s)
	cfg.LoadPreferences = func(context.Context, int64) ([]Preference, error) {
		return []Preference{
			{Person: true, Car: true, MinConfidence: 0.5, MinObjectSize: 0.04},
			{Person: true, MinConfidence: 0.5, MinObjectSize: 0.05, PlateOCR: true},
			{Car: true, MinConfidence: 0.75, MinObjectSize: 0.01, PlateOCR: true},
		}, nil
	}
	cfg.Detector = detectorFunc(func(_ context.Context, f Frame) ([]Detection, error) {
		x := int64(f.Pixels[0]) * 60
		return []Detection{
			box("unknown", x, 0, 0.875), box("dog", x, 0, 0.875),
			box("person", x, 0, 0.25), box("car", x, -1, 0.875),
			box("car", x, 0, []float64{0.625, 0.875}[f.Pixels[0]]), // average exactly 0.75
			box("car", x, 300, 0.625),                              // car, but no matching OCR pref
			{"person", Box{x, 600, 150, 200}, 0.875},               // passes global minima, not paired prefs
			box("person", x, 800, 0.875),                           // meets paired preference
		}, nil
	})
	var readBoxes []Box
	cfg.ReadPlate = func(_ context.Context, _ Frame, box Box) (string, error) {
		readBoxes = append(readBoxes, box)
		return "TEST123", nil
	}
	var writes []store.MotionDetection
	cfg.Store = persistFunc(func(_ context.Context, _ int64, d store.MotionDetection) (store.MotionWriteResult, error) {
		writes = append(writes, d)
		return store.MotionWriteResult{EventID: 1}, nil
	})
	if err := Run(context.Background(), cameraID, cfg); !errors.Is(err, ErrSourceExhausted) {
		t.Fatal(err)
	}
	if !slices.Equal(readBoxes, []Box{{60, 0, 200, 200}}) || len(writes) != 3 || writes[0].Confidence != 0.75 || writes[0].LicensePlate != "TEST123" ||
		writes[1].Y != 300 || writes[1].LicensePlate != "" || writes[2].ObjectType != "person" || writes[2].Y != 800 {
		t.Fatalf("OCR = %v, writes = %+v", readBoxes, writes)
	}
}
