// Package motion orchestrates one camera's motion session. It does not open a
// camera, run a model, write photos, or dispatch notifications itself.
package motion

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var (
	// ErrSourceUnavailable indicates a retryable open or read failure (e.g. a
	// stalled decoder). EOF or an incomplete final frame is also retryable.
	ErrSourceUnavailable = errors.New("motion frame source unavailable")
	ErrSourceExhausted   = errors.New("motion frame source retry limit reached")
)

// Clock supplies session time and cancellable retry delays. When Now returns
// monotonic time (like time.Now), cooldown and refresh use it, not wall time.
type Clock interface {
	Now() time.Time
	Sleep(context.Context, time.Duration) error
}

// Frame is one decoded frame, in capture order. The source owns Pixels until
// the next Next call or Close. Its format is agreed with the detector/reader.
// A zero CapturedAt uses the wall time at receipt. Estimated marks decoder
// burst timestamps, which the session checks for staleness before analysis.
type Frame struct {
	CapturedAt    time.Time
	Estimated     bool
	Width, Height int64
	Pixels        []byte
}

type FrameSource interface {
	Next(context.Context) (Frame, error)
	// Close releases the source before retry or return, including cancellation.
	// Implementations must not block indefinitely.
	Close()
}

// Box is in pixels, with coordinates already converted from detector output.
type Box struct{ X, Y, Width, Height int64 }

// Detection is a single-frame model result, not a tracked motion event.
type Detection struct {
	ObjectType string // person, dog, cat, or car; other classes are ignored
	Box        Box
	Confidence float64
}

type Detector interface {
	Detect(context.Context, Frame) ([]Detection, error)
}

type Store interface {
	PersistMotionDetection(context.Context, int64, store.MotionDetection) (store.MotionWriteResult, error)
}

// Preference describes an already-authorized user's motion filters. It can
// match even if push is disabled; only the store decides recipients and commits.
type Preference = store.MotionPreference

// FrameWriter persists a matched event synchronously. The frame is borrowed
// only for the duration of the call; never retain its pixels.
type FrameWriter func(context.Context, int64, store.MotionDetection, Frame) (store.MotionWriteResult, error)

type Config struct {
	Detector Detector
	// Set exactly one of Store (metadata only) or WriteFrame (e.g. local JPEG).
	Store      Store
	WriteFrame FrameWriter
	// OpenFrames opens one source attempt. The adapter owns source selection,
	// sampling (1 fps in Python), timestamp estimation and read timeouts.
	OpenFrames func(context.Context, int64) (FrameSource, error)
	// LoadPreferences returns only motion-enabled preferences of users with
	// current camera access. Return empty for a disabled, paused, provider-backed
	// or missing camera, or if its owner cannot use motion detection.
	LoadPreferences func(context.Context, int64) ([]Preference, error)
	// ReadPlate is optional and called only for cars matching an OCR-enabled
	// preference. The store rechecks permission before retaining the plate.
	ReadPlate func(context.Context, Frame, Box) (string, error)
	// OnFrameError optionally observes nonterminal inference/OCR/write errors.
	OnFrameError func(error)
	Clock        Clock // nil uses the system clock
	// Cooldown returns the current configured delay between events. Nil or
	// zero permits multiple events on the same frame.
	Cooldown     func() time.Duration
	MaxFrameAge  time.Duration // zero uses the pinned 10s for estimated frames
	RestartLimit int           // zero uses the pinned 5 consecutive empty attempts
}

// Detect typed nil dependencies before dispatching to a session goroutine.
func missingDependency(dep any) bool {
	v := reflect.ValueOf(dep)
	switch v.Kind() {
	case reflect.Invalid:
		return true
	case reflect.Pointer, reflect.Func, reflect.Map, reflect.Slice, reflect.Chan:
		return v.IsNil()
	}
	return false
}

// Validate checks session configuration without opening a source or starting work.
func (cfg Config) Validate(cameraID int64) error {
	if cameraID <= 0 || cameraID > math.MaxInt32 || missingDependency(cfg.Detector) ||
		(cfg.Store == nil) == (cfg.WriteFrame == nil) || (cfg.Store != nil && missingDependency(cfg.Store)) ||
		(cfg.Clock != nil && missingDependency(cfg.Clock)) ||
		cfg.OpenFrames == nil || cfg.LoadPreferences == nil || cfg.MaxFrameAge < 0 || cfg.RestartLimit < 0 {
		return errors.New("invalid motion session configuration")
	}
	return nil
}

// Run processes a single camera until canceled, ineligible, or the source
// stops retrying. Call only from the trusted owner of an activated camera
// worker. The caller must prevent overlapping runs for that camera and cancel
// ctx on deactivation or lease loss. All blocking dependencies must honor ctx.
// State (including tracks and cooldown) survives source restarts within Run.
func Run(ctx context.Context, cameraID int64, cfg Config) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := cfg.Validate(cameraID); err != nil {
		return err
	}
	if cfg.Clock == nil {
		cfg.Clock = systemClock{}
	}
	if cfg.MaxFrameAge == 0 {
		cfg.MaxFrameAge = 10 * time.Second
	}
	if cfg.RestartLimit == 0 {
		cfg.RestartLimit = 5
	}
	s := session{cameraID: cameraID, cfg: cfg}
	emptyAttempts, delay := 0, time.Second
	for {
		eligible, err := s.refresh(ctx)
		if err != nil || !eligible {
			return err
		}
		frames, retry, err := s.runSource(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !retry {
			return err
		}
		if frames {
			emptyAttempts, delay = 0, time.Second
		} else {
			emptyAttempts++
			if emptyAttempts >= cfg.RestartLimit {
				return fmt.Errorf("%w: %w", ErrSourceExhausted, err)
			}
		}
		if err := cfg.Clock.Sleep(ctx, delay); err != nil {
			return err
		}
		delay = min(delay*2, 30*time.Second)
	}
}

type session struct {
	cameraID   int64
	cfg        Config
	prefs      []Preference
	checkedAt  time.Time
	lastCommit time.Time
	committed  bool
	tracks     tracker
}

func (s *session) refresh(ctx context.Context) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if len(s.prefs) != 0 && s.cfg.Clock.Now().Sub(s.checkedAt) < 5*time.Second {
		return true, nil
	}
	prefs, err := s.cfg.LoadPreferences(ctx, s.cameraID)
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	if err != nil {
		return false, fmt.Errorf("load motion preferences: %w", err)
	}
	s.prefs, s.checkedAt = prefs, s.cfg.Clock.Now()
	return len(prefs) != 0, nil
}

func (s *session) runSource(ctx context.Context) (received, retry bool, err error) {
	source, err := s.cfg.OpenFrames(ctx, s.cameraID)
	if err != nil {
		return false, retrySource(err), err
	}
	if missingDependency(source) {
		return false, false, errors.New("missing motion frame source")
	}
	defer source.Close()
	for ctx.Err() == nil {
		frame, err := source.Next(ctx)
		if ctx.Err() != nil {
			return received, false, ctx.Err()
		}
		if err != nil {
			return received, retrySource(err), err
		}
		received = true // even stale frames count as source progress
		wall := s.cfg.Clock.Now().Round(0)
		if frame.CapturedAt.IsZero() {
			frame.CapturedAt = wall
		} else {
			frame.CapturedAt = frame.CapturedAt.Round(0)
		}
		if frame.Estimated && wall.Sub(frame.CapturedAt) > s.cfg.MaxFrameAge {
			continue
		}
		eligible, err := s.refresh(ctx)
		if err != nil {
			return received, false, err
		}
		if !eligible || s.process(ctx, frame) {
			return received, false, nil
		}
	}
	return received, false, ctx.Err()
}

func retrySource(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, ErrSourceUnavailable)
}

func (s *session) coolingDown() bool {
	if !s.committed || s.cfg.Cooldown == nil {
		return false
	}
	delay := s.cfg.Cooldown()
	return delay > 0 && s.cfg.Clock.Now().Sub(s.lastCommit) < delay
}

// process reports whether the camera lost eligibility at the write boundary.
func (s *session) process(ctx context.Context, frame Frame) bool {
	if ctx.Err() != nil || s.coolingDown() {
		return false
	}
	if frame.Width <= 0 || frame.Height <= 0 || frame.Width > math.MaxInt32 || frame.Height > math.MaxInt32 {
		return false
	}
	detections, err := s.cfg.Detector.Detect(ctx, frame)
	if ctx.Err() != nil {
		return false
	}
	if err != nil {
		s.frameError(err)
		return false
	}
	area := float64(frame.Width * frame.Height)
	filtered := s.filter(frame, detections, area)
	// Empty frames also clear visibility and retire expired tracks.
	for _, obj := range s.tracks.update(filtered, frame.CapturedAt) {
		if ctx.Err() != nil {
			break
		}
		box := obj.latest
		confidence := obj.averageConfidence()
		size := float64(box.Width*box.Height) / area
		match, ocr := s.match(obj.kind, confidence, size)
		if !match {
			continue
		}
		var plate string
		if obj.kind == "car" && ocr && s.cfg.ReadPlate != nil {
			plate, err = s.cfg.ReadPlate(ctx, frame, box)
			if ctx.Err() != nil {
				break
			}
			if err != nil {
				s.frameError(err)
				break // as with inference failure, abandon the rest of this frame
			}
		}
		if ctx.Err() != nil {
			break
		}
		d := store.MotionDetection{
			DetectedAt: frame.CapturedAt.Unix(), ObjectType: obj.kind, Confidence: confidence, ObjectSize: size,
			X: box.X, Y: box.Y, Width: box.Width, Height: box.Height, LicensePlate: plate,
		}
		var out store.MotionWriteResult
		if s.cfg.WriteFrame != nil {
			out, err = s.cfg.WriteFrame(ctx, s.cameraID, d, frame)
		} else {
			out, err = s.cfg.Store.PersistMotionDetection(ctx, s.cameraID, d)
		}
		if ctx.Err() != nil {
			break
		}
		if errors.Is(err, store.ErrMotionCameraIneligible) {
			return true
		}
		if err != nil {
			s.frameError(err)
		}
		// Photo finalization can fail after the event was committed.
		if out.EventID > 0 {
			s.lastCommit, s.committed = s.cfg.Clock.Now(), true
			if s.coolingDown() {
				break
			}
		}
	}
	return false
}

func (s *session) frameError(err error) {
	if s.cfg.OnFrameError != nil {
		s.cfg.OnFrameError(err)
	}
}

func (s *session) filter(frame Frame, detections []Detection, area float64) []Detection {
	// Python's initial tracker filter uses independent minima across all
	// preferences, not a paired preference match. Match again on the track.
	minConfidence, minSize := s.prefs[0].MinConfidence, s.prefs[0].MinObjectSize
	for _, p := range s.prefs[1:] {
		minConfidence, minSize = min(minConfidence, p.MinConfidence), min(minSize, p.MinObjectSize)
	}
	var filtered []Detection
	for _, d := range detections {
		b := d.Box
		if b.X < 0 || b.Y < 0 || b.Width <= 0 || b.Height <= 0 || b.X > frame.Width-b.Width || b.Y > frame.Height-b.Height ||
			!(d.Confidence >= 0 && d.Confidence <= 1) || !meetsThresholds(d.Confidence, float64(b.Width*b.Height)/area, minConfidence, minSize) {
			continue
		}
		for _, p := range s.prefs {
			if detects(p, d.ObjectType) {
				filtered = append(filtered, d)
				if len(filtered) == maxFrameDetections {
					return filtered
				}
				break
			}
		}
	}
	return filtered
}

func (s *session) match(kind string, confidence, size float64) (match, ocr bool) {
	for _, p := range s.prefs {
		if detects(p, kind) && meetsThresholds(confidence, size, p.MinConfidence, p.MinObjectSize) {
			match, ocr = true, ocr || p.PlateOCR
		}
	}
	return
}

// Compare at MySQL FLOAT precision, just like PersistMotionDetection.
func meetsThresholds(confidence, size, minConfidence, minSize float64) bool {
	return float32(confidence) >= float32(minConfidence) && float32(size) >= float32(minSize)
}

func detects(p Preference, kind string) bool {
	switch kind {
	case "person":
		return p.Person
	case "dog":
		return p.Dog
	case "cat":
		return p.Cat
	case "car":
		return p.Car
	default:
		return false
	}
}

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

func (systemClock) Sleep(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}
