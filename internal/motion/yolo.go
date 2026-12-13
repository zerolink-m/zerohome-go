package motion

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
)

const (
	yoloSide    = 640
	yoloPlane   = yoloSide * yoloSide
	yoloAnchors = 8400 // 80² + 40² + 20² at strides 8, 16, 32
)

// YOLOOutput is the contiguous float32 [1,84,8400] output of a static COCO
// YOLOv8 detection export without NMS. Channels are cx, cy, width, height in
// model pixels followed by 80 class probabilities (no objectness channel).
type YOLOOutput struct {
	Shape [3]int
	Data  []float32
}

// YOLOEngine runs a caller-owned model. Input is contiguous RGB float32
// [1,3,640,640] in [0,1]. Honor cancellation, don't retain input, and keep
// output valid until the next call. The caller owns model setup and teardown.
type YOLOEngine func(context.Context, []float32) (YOLOOutput, error)

type yoloDetector struct {
	run   YOLOEngine
	busy  chan struct{}
	input []float32
}

// NewYOLODetector accepts packed BGR24 frames. Share one returned Detector
// across sessions per engine: it serializes preprocessing, inference and
// decoding so queued callers don't allocate tensors or race model buffers.
func NewYOLODetector(run YOLOEngine) (Detector, error) {
	if run == nil {
		return nil, errors.New("missing YOLO engine")
	}
	return &yoloDetector{run: run, busy: make(chan struct{}, 1), input: make([]float32, 3*yoloPlane)}, nil
}

func (d *yoloDetector) Detect(ctx context.Context, frame Frame) ([]Detection, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case d.busy <- struct{}{}:
		defer func() { <-d.busy }()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if frame.Width < 1 || frame.Height < 1 || frame.Width > 8192 || frame.Height > 8192 ||
		frame.Width*frame.Height > 8192*4320 || int64(len(frame.Pixels)) != 3*frame.Width*frame.Height {
		return nil, errors.New("invalid YOLO BGR24 frame")
	}
	defer clear(d.input)
	transform, err := letterbox(ctx, frame, d.input)
	if err != nil {
		return nil, err
	}
	output, err := d.run(ctx, d.input)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, fmt.Errorf("run YOLO model: %w", err)
	}
	return transform.decode(ctx, output)
}

type yoloTransform struct {
	width, height int
	left, top     int
	gain          float64
}

// Sample at pixel centers with edge replication, like INTER_LINEAR.
func yoloSample(i, src, dst int) (int, int, float64) {
	p := max(0, (float64(i)+0.5)*float64(src)/float64(dst)-0.5)
	return int(p), min(int(p)+1, src-1), p - float64(int(p))
}

func letterbox(ctx context.Context, f Frame, input []float32) (yoloTransform, error) {
	w, h := int(f.Width), int(f.Height)
	gain := yoloSide / float64(max(w, h))
	rw := max(1, int(math.RoundToEven(float64(w)*gain)))
	rh := max(1, int(math.RoundToEven(float64(h)*gain)))
	t := yoloTransform{w, h, (yoloSide - rw) / 2, (yoloSide - rh) / 2, gain}
	for i := range input {
		input[i] = 114.0 / 255
	}
	for y := 0; y < rh; y++ {
		if err := ctx.Err(); err != nil {
			return t, err
		}
		y0, y1, fy := yoloSample(y, h, rh)
		for x := 0; x < rw; x++ {
			x0, x1, fx := yoloSample(x, w, rw)
			dst := (y+t.top)*yoloSide + x + t.left
			for c := 0; c < 3; c++ {
				a := (1-fx)*float64(f.Pixels[(y0*w+x0)*3+c]) + fx*float64(f.Pixels[(y0*w+x1)*3+c])
				b := (1-fx)*float64(f.Pixels[(y1*w+x0)*3+c]) + fx*float64(f.Pixels[(y1*w+x1)*3+c])
				input[(2-c)*yoloPlane+dst] = float32(math.Round((1-fy)*a+fy*b)) / 255
			}
		}
	}
	return t, nil
}

type yoloCandidate struct {
	class          int
	score          float32
	x1, y1, x2, y2 float64
}

func (a yoloCandidate) suppresses(b yoloCandidate) bool {
	if a.class != b.class {
		return false
	}
	w := min(a.x2, b.x2) - max(a.x1, b.x1)
	h := min(a.y2, b.y2) - max(a.y1, b.y1)
	if w <= 0 || h <= 0 {
		return false
	}
	union := (a.x2-a.x1)*(a.y2-a.y1) + (b.x2-b.x1)*(b.y2-b.y1) - w*h
	return w*h > 0.7*union
}

func (t yoloTransform) decode(ctx context.Context, out YOLOOutput) ([]Detection, error) {
	if out.Shape != [3]int{1, 84, yoloAnchors} || len(out.Data) != 84*yoloAnchors {
		return nil, errors.New("expected YOLO output [1,84,8400]")
	}
	var candidates []yoloCandidate
anchors:
	for i := 0; i < yoloAnchors; i++ {
		if i%256 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		at := func(channel int) float64 { return float64(out.Data[channel*yoloAnchors+i]) }
		x, y, w, h := at(0), at(1), at(2), at(3)
		if !(w > 0 && h > 0) || math.IsNaN(x) || math.IsNaN(y) || math.IsInf(math.Abs(x)+math.Abs(y)+w+h, 0) {
			continue
		}
		class, score := 0, float32(0)
		for k := 0; k < 80; k++ {
			p := out.Data[(4+k)*yoloAnchors+i]
			if !(p >= 0 && p <= 1) {
				continue anchors
			}
			if p > score {
				class, score = k, p
			}
		}
		if score > 0.25 {
			candidates = append(candidates, yoloCandidate{class, score, x - w/2, y - h/2, x + w/2, y + h/2})
		}
	}
	slices.SortStableFunc(candidates, func(a, b yoloCandidate) int {
		return cmp.Compare(b.score, a.score)
	})
	// Apply class-aware NMS and the model's limit before motion class
	// filtering. Suppression uses unrounded, unclipped model coordinates.
	kept := candidates[:0]
	var detections []Detection
	kind := [...]string{0: "person", 2: "car", 15: "cat", 16: "dog"}
next:
	for _, c := range candidates {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for _, k := range kept {
			if k.suppresses(c) {
				continue next
			}
		}
		kept = append(kept, c)
		if c.class < len(kind) && kind[c.class] != "" {
			if box := t.scale(c); box.Width > 0 && box.Height > 0 {
				detections = append(detections, Detection{ObjectType: kind[c.class], Box: box, Confidence: float64(c.score)})
			}
		}
		if len(kept) == maxFrameDetections {
			break
		}
	}
	return detections, nil
}

func (t yoloTransform) scale(c yoloCandidate) Box {
	unpad := func(v float64, pad, limit int) float64 {
		return min(float64(limit), max(0, (v-float64(pad))/t.gain))
	}
	x1, x2 := unpad(c.x1, t.left, t.width), unpad(c.x2, t.left, t.width)
	y1, y2 := unpad(c.y1, t.top, t.height), unpad(c.y2, t.top, t.height)
	// Python truncates the extents, not the right and bottom edges.
	return Box{int64(x1), int64(y1), int64(x2 - x1), int64(y2 - y1)}
}
