package motion

import (
	"context"
	"errors"
	"math"
	"slices"
	"testing"
)

// Synthetic tensor fixtures exercise processing, not a trained model.
func testYOLOOutput() YOLOOutput {
	return YOLOOutput{Shape: [3]int{1, 84, 8400}, Data: make([]float32, 84*8400)}
}

func (o YOLOOutput) put(i, class int, score, x, y, w, h float32) {
	for k, v := range [...]float32{x, y, w, h} {
		o.Data[k*8400+i] = v
	}
	o.Data[(4+class)*8400+i] = score
}

func TestYOLODetector(t *testing.T) {
	frame := Frame{Width: 1280, Height: 640, Pixels: make([]byte, 1280*640*3)}
	copy(frame.Pixels, []byte{4, 8, 255, 4, 8, 1})
	out := testYOLOOutput()
	out.put(0, 0, .75, 320, 320, 100, 100)
	out.put(1, 0, .875, 321, 320, 100, 100) // higher score suppresses first
	out.put(2, 2, .75, 321, 320, 100, 100)  // different class survives
	out.put(3, 15, .5, 20, 160, 50, 80)     // clipped left and top
	out.put(4, 16, .5, 620, 470, 80, 40)    // clipped right and bottom
	out.put(5, 16, .9, 200, 40, 20, 20)     // padding only
	out.put(6, 0, .25, 400, 320, 10, 10)
	out.put(7, 0, .8, 450, 320, 10, 10)
	out.put(7, 79, .9, 450, 320, 10, 10) // argmax over all classes
	out.put(8, 0, .9, 40, 320, -10, 10)
	out.put(9, 0, .95, 40, 320, 10, float32(math.Inf(1)))
	out.put(10, 0, .99, 40, 320, 10, 10)
	out.put(10, 3, float32(math.NaN()), 40, 320, 10, 10)
	out.put(11, 0, 1.1, 40, 320, 10, 10)
	out.put(8399, 0, .375, 40.5, 320, 10.75, 10)
	d, err := NewYOLODetector(func(ctx context.Context, in []float32) (YOLOOutput, error) {
		if len(in) != 3*640*640 {
			t.Fatalf("input length %d", len(in))
		}
		for c, v := range []float32{64, 4, 2} {
			plane := in[c*640*640:]
			if plane[0] != float32(114)/255 || plane[480*640] != float32(114)/255 || plane[160*640] != v/255 {
				t.Fatalf("channel %d: padding or bilinear resize incorrect: %v", c, plane[160*640])
			}
		}
		return out, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := d.Detect(t.Context(), frame)
	want := []Detection{
		{"person", Box{542, 220, 200, 200}, .875},
		{"car", Box{542, 220, 200, 200}, .75},
		{"cat", Box{0, 0, 90, 80}, .5},
		{"dog", Box{1160, 580, 120, 60}, .5},
		{"person", Box{70, 310, 21, 20}, .375},
	}
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("got %+v, %v; want %+v", got, err, want)
	}
}

func TestYOLOPortraitAndLimit(t *testing.T) {
	frame := Frame{Width: 321, Height: 640, Pixels: make([]byte, 321*640*3)}
	out := testYOLOOutput()
	for i := 0; i < 302; i++ {
		out.put(i, 0, .5, 160, float32(2*i+1), 2, 2)
	}
	out.put(0, 79, .8, 160, 1, 2, 2) // counts against max_det before class filtering
	d, err := NewYOLODetector(func(context.Context, []float32) (YOLOOutput, error) { return out, nil })
	if err != nil {
		t.Fatal(err)
	}
	got, err := d.Detect(t.Context(), frame)
	if err != nil || len(got) != 299 || got[0].Box != (Box{0, 2, 2, 2}) || got[298].Box.Y != 598 {
		t.Fatalf("portrait scaling or model limit: %d results, %v", len(got), err)
	}
}

func TestYOLOValidation(t *testing.T) {
	if _, err := NewYOLODetector(nil); err == nil {
		t.Fatal("accepted nil engine")
	}
	failure := errors.New("engine failed")
	calls := 0
	d, err := NewYOLODetector(func(context.Context, []float32) (YOLOOutput, error) { calls++; return YOLOOutput{}, failure })
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range []Frame{{}, {Width: math.MaxInt64, Height: 2}, {Width: 8192, Height: 8192}, {Width: 1, Height: 1, Pixels: make([]byte, 4)}, {Width: 1, Height: 1, Pixels: make([]byte, 2)}} {
		if _, err := d.Detect(t.Context(), f); err == nil {
			t.Fatal("invalid frame accepted")
		}
	}
	valid := Frame{Width: 1, Height: 1, Pixels: make([]byte, 3)}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := d.Detect(ctx, valid); !errors.Is(err, context.Canceled) || calls != 0 {
		t.Fatalf("canceled: %v, calls %d", err, calls)
	}
	if _, err := d.Detect(t.Context(), valid); !errors.Is(err, failure) {
		t.Fatalf("engine failure: %v", err)
	}
	out := testYOLOOutput()
	for _, bad := range []YOLOOutput{{[3]int{1, 8400, 84}, out.Data}, {out.Shape, out.Data[1:]}, {out.Shape, append(out.Data, 0)}} {
		if _, err := (yoloTransform{}).decode(t.Context(), bad); err == nil {
			t.Fatal("invalid output accepted")
		}
	}
}
