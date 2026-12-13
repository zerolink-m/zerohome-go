package motion

import (
	"math"
	"time"
)

// The pinned ObjectTracker greedily matches same-class boxes by IoU in
// creation order. Keep only the history needed for motion and confidence.
type tracker []track

type track struct {
	kind                string
	first, latest       Box
	firstSeen, lastSeen time.Time
	sumConfidence       float64
	count               int
	visible             bool
}

func (t *tracker) update(detections []Detection, at time.Time) []track {
	live := (*t)[:0]
	for _, obj := range *t {
		if at.Sub(obj.lastSeen) <= 2*time.Second {
			obj.visible = false
			live = append(live, obj)
		}
	}
	clear((*t)[len(live):])
	for _, d := range detections {
		best, overlap := -1, 0.3
		for i, obj := range live {
			if !obj.visible && obj.kind == d.ObjectType {
				if iou := intersectionOverUnion(d.Box, obj.latest); iou > overlap {
					best, overlap = i, iou
				}
			}
		}
		if best < 0 {
			best = len(live)
			live = append(live, track{kind: d.ObjectType, first: d.Box, firstSeen: at})
		}
		obj := &live[best]
		obj.latest, obj.lastSeen, obj.visible = d.Box, at, true
		obj.sumConfidence += d.Confidence
		obj.count++
	}
	*t = live
	var moving []track
	for _, obj := range live {
		if obj.visible && at.Sub(obj.firstSeen) >= 500*time.Millisecond &&
			math.Hypot(float64(obj.latest.X-obj.first.X), float64(obj.latest.Y-obj.first.Y)) > 50 {
			moving = append(moving, obj)
		}
	}
	return moving
}

func intersectionOverUnion(a, b Box) float64 {
	w := min(a.X+a.Width, b.X+b.Width) - max(a.X, b.X)
	h := min(a.Y+a.Height, b.Y+b.Height) - max(a.Y, b.Y)
	if w <= 0 || h <= 0 {
		return 0
	}
	intersection := w * h
	return float64(intersection) / float64(a.Width*a.Height+b.Width*b.Height-intersection)
}
