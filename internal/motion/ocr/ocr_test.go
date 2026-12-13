package ocr

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	"math"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/motion"
)

func TestReadPlate(t *testing.T) {
	frame := motion.Frame{Width: 6, Height: 12, Pixels: make([]byte, 6*12*3)}
	car := motion.Box{X: 1, Y: 1, Width: 4, Height: 10}
	// Only rows 7..10 and columns 1..4 belong to the lower crop.
	for y := 7; y <= 10; y++ {
		copy(frame.Pixels[(y*6+1)*3:], []byte{255, 0, 0, 0, 0, 255, 40, 40, 40, 90, 90, 90})
	}
	before := bytes.Clone(frame.Pixels)
	read := Recognizer(func(_ context.Context, crop *image.Gray) ([]Candidate, error) {
		if crop.Rect != image.Rect(0, 0, 4, 4) || !bytes.Equal(crop.Pix, bytes.Repeat([]byte{0, 255, 0, 255}, 4)) {
			t.Fatalf("wrong binary crop: %+v", crop)
		}
		return []Candidate{{"A000ZZ00", 0.49}, {"noise", 1}, {" я-000.жz 000 ", 0.5}, {"B000ZZ00", 1}}, nil
	})
	cfg := motion.Config{ReadPlate: read.ReadPlate}
	got, err := cfg.ReadPlate(t.Context(), frame, car)
	if err != nil || got != "Я000ЖZ 000" || !bytes.Equal(before, frame.Pixels) {
		t.Fatalf("got %q, %v; frame unchanged: %t", got, err, bytes.Equal(before, frame.Pixels))
	}
}

func TestFilter(t *testing.T) {
	for input, want := range map[string]string{
		"a000zz00": "A000ZZ 00", "яя000000": "ЯЯ0000 00", "a0000zz": "A0000ZZ",
		"A000ZZ0": "", "A000ZZ0000": "", "00000000": "", "ZZZZZZZZ": "", "xA000ZZ00": "",
		"A000ZZ٠٠": "", "A000ZZ00\xff": "", strings.Repeat(" ", 256) + "A000ZZ00": "",
	} {
		if got := firstPlate([]Candidate{{input, 1}}); got != want {
			t.Errorf("%q: got %q, want %q", input, got, want)
		}
	}
	for _, c := range []float64{-1, 0.499, 1.1, math.Inf(1), math.NaN()} {
		if firstPlate([]Candidate{{"A000ZZ00", c}}) != "" {
			t.Errorf("accepted confidence %v", c)
		}
	}
}

func TestInvalidCrop(t *testing.T) {
	read := Recognizer(func(context.Context, *image.Gray) ([]Candidate, error) {
		t.Fatal("recognizer called")
		return nil, nil
	})
	unit := motion.Box{Width: 1, Height: 1}
	frame := motion.Frame{Width: 1, Height: 1, Pixels: make([]byte, 3)}
	wide := motion.Frame{Width: maxCropPixels + 1, Height: 1, Pixels: make([]byte, 3*(maxCropPixels+1))}
	for _, tc := range []struct {
		f motion.Frame
		b motion.Box
	}{
		{motion.Frame{}, unit}, {motion.Frame{Width: math.MaxInt64, Height: math.MaxInt64, Pixels: frame.Pixels}, unit},
		{motion.Frame{Width: 1, Height: 2, Pixels: frame.Pixels}, unit}, {motion.Frame{Width: 1, Height: 1, Pixels: make([]byte, 4)}, unit},
		{frame, motion.Box{}}, {frame, motion.Box{X: -1, Width: 1, Height: 1}}, {frame, motion.Box{Y: math.MaxInt64, Width: 1, Height: 1}},
		{frame, motion.Box{X: 1, Width: math.MaxInt64, Height: 1}}, {wide, motion.Box{Width: wide.Width, Height: 1}},
	} {
		if got, err := read.ReadPlate(t.Context(), tc.f, tc.b); got != "" || !errors.Is(err, ErrInvalidCrop) {
			t.Errorf("got %q, %v", got, err)
		}
	}
}

func TestRecognitionLifecycle(t *testing.T) {
	frame := motion.Frame{Width: 1, Height: 1, Pixels: []byte{0, 0, 0}}
	car := motion.Box{Width: 1, Height: 1}
	if _, err := Recognizer(nil).ReadPlate(t.Context(), frame, car); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("nil engine: %v", err)
	}
	for _, tc := range []struct {
		name  string
		calls int
		plate string
		err   error
	}{
		{"canceled", 0, "", context.Canceled}, {"during", 1, "", context.Canceled}, {"backoff", 1, "", context.Canceled},
		{"timeout", 1, "", context.DeadlineExceeded}, {"miss", 1, "", nil}, {"permanent", 1, "", ErrUnavailable},
		{"exhausted", 2, "", ErrTemporary}, {"retry", 2, "A000ZZ 00", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if tc.name == "canceled" {
					cancel()
				}
				calls := 0
				read := Recognizer(func(ctx context.Context, _ *image.Gray) ([]Candidate, error) {
					calls++
					result := []Candidate{{"A000ZZ00", 1}}
					switch tc.name {
					case "during":
						cancel()
					case "timeout":
						<-ctx.Done()
					case "miss":
						return nil, nil
					case "permanent":
						return result, ErrUnavailable
					case "backoff":
						time.AfterFunc(time.Millisecond, cancel)
						return nil, ErrTemporary
					case "exhausted", "retry":
						if calls == 1 || tc.name == "exhausted" {
							return result, fmt.Errorf("engine: %w", ErrTemporary)
						}
					}
					return result, nil
				})
				got, err := read.ReadPlate(ctx, frame, car)
				if got != tc.plate || !errors.Is(err, tc.err) || calls != tc.calls {
					t.Fatalf("got %q, %v after %d calls", got, err, calls)
				}
			})
		})
	}
}
