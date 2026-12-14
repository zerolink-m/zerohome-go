package ocr

import (
	"context"
	"errors"
	"image"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/motion"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type syntheticScene struct {
	frame  motion.Frame
	closed bool
}

func (s *syntheticScene) Next(context.Context) (motion.Frame, error) {
	if s.frame.CapturedAt.Unix() >= 4 {
		return motion.Frame{}, errors.New("unexpected extra frame")
	}
	s.frame.CapturedAt = s.frame.CapturedAt.Add(time.Second)
	return s.frame, nil
}

func (s *syntheticScene) Close() { s.closed = true }

func (*syntheticScene) Detect(_ context.Context, f motion.Frame) ([]motion.Detection, error) {
	// Establish tracks on frame one, then move them past the motion threshold.
	x := min(f.CapturedAt.Unix()-1, 1) * 60
	return []motion.Detection{
		{ObjectType: "car", Confidence: .9, Box: motion.Box{X: x, Width: 160, Height: 100}},
		{ObjectType: "car", Confidence: .6, Box: motion.Box{X: x, Y: 100, Width: 160, Height: 80}},
		{ObjectType: "person", Confidence: .9, Box: motion.Box{X: x, Y: 180, Width: 160, Height: 60}},
		{ObjectType: "car", Confidence: .9, Box: motion.Box{Y: 240, Width: 160, Height: 40}}, // stationary
	}, nil
}

func TestSessionReadPlate(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	scene := &syntheticScene{frame: motion.Frame{
		CapturedAt: time.Unix(0, 0), Width: 220, Height: 280, Pixels: make([]byte, 220*280*3),
	}}
	var calls int
	read := Recognizer(func(engineCtx context.Context, crop *image.Gray) ([]Candidate, error) {
		calls++
		if crop.Rect != image.Rect(0, 0, 160, 34) || scene.frame.CapturedAt.Unix() != int64(calls+1) {
			t.Fatalf("unexpected recognition %d on frame %d: %v", calls, scene.frame.CapturedAt.Unix(), crop.Rect)
		}
		switch calls {
		case 1:
			return nil, ErrUnavailable // abandon this frame, then recover
		case 3:
			cancel() // even a late successful result must not be written
			if !errors.Is(engineCtx.Err(), context.Canceled) {
				t.Fatal("recognizer did not inherit session cancellation")
			}
		}
		return []Candidate{{"A000ZZ00", .4}, {" я-000.жz 000 ", .9}}, nil
	})
	var frameErrors []error
	var writes []store.MotionDetection
	err := motion.Run(ctx, 1, motion.Config{
		Detector:   scene,
		OpenFrames: func(context.Context, int64) (motion.FrameSource, error) { return scene, nil },
		LoadPreferences: func(context.Context, int64) ([]motion.Preference, error) {
			return []motion.Preference{
				{Car: true}, // lower-confidence car still gets an event
				{Car: true, PlateOCR: true, MinConfidence: .75},
				{Person: true, PlateOCR: true},
			}, nil
		},
		ReadPlate:    read.ReadPlate,
		OnFrameError: func(err error) { frameErrors = append(frameErrors, err) },
		WriteFrame: func(_ context.Context, _ int64, d store.MotionDetection, _ motion.Frame) (store.MotionWriteResult, error) {
			writes = append(writes, d)
			return store.MotionWriteResult{EventID: int64(len(writes))}, nil
		},
	})
	if !errors.Is(err, context.Canceled) || !scene.closed || calls != 3 {
		t.Fatalf("session error = %v, closed = %t, calls = %d", err, scene.closed, calls)
	}
	if len(frameErrors) != 1 || !errors.Is(frameErrors[0], ErrUnavailable) {
		t.Fatalf("frame errors = %v", frameErrors)
	}
	if len(writes) != 3 {
		t.Fatalf("writes = %+v", writes)
	}
	for i, want := range []struct {
		kind  string
		y     int64
		plate string
	}{{"car", 0, "Я000ЖZ 000"}, {"car", 100, ""}, {"person", 180, ""}} {
		d := writes[i]
		if d.DetectedAt != 3 || d.ObjectType != want.kind || d.Y != want.y || d.LicensePlate != want.plate {
			t.Errorf("write %d = %+v, want frame 3 %+v", i, d, want)
		}
	}
}
