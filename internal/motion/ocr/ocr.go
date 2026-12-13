// Package ocr prepares car crops for a local recognizer and filters its output.
package ocr

import (
	"context"
	"errors"
	"image"
	"regexp"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/zerolink-m/zerohome-go/internal/motion"
)

var (
	ErrUnavailable = errors.New("ocr: no recognizer configured")
	ErrInvalidCrop = errors.New("ocr: invalid frame or car crop")
	ErrTemporary   = errors.New("ocr: temporary recognition failure")
)

// Candidate is one recognition result in engine order, with confidence in [0,1].
type Candidate struct {
	Text       string
	Confidence float64
}

// Recognizer adapts a local OCR engine. It must honor cancellation, treat the
// binary crop as read-only, and not retain it. Return or wrap ErrTemporary for
// a retryable failure. Errors must not include recognized text or image data.
type Recognizer func(context.Context, *image.Gray) ([]Candidate, error)

// ReadPlate is suitable for motion.Config.ReadPlate with packed BGR24 frames.
// A successful call without a matching plate returns an empty string. Retry
// only temporary engine failures, once, within the same two-second budget.
func (recognize Recognizer) ReadPlate(ctx context.Context, frame motion.Frame, car motion.Box) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if recognize == nil {
		return "", ErrUnavailable
	}
	crop, err := prepare(ctx, frame, car)
	if err != nil {
		return "", err
	}
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		results, err := recognize(ctx, crop)
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		if err == nil {
			return firstPlate(results), nil
		}
		if attempt != 0 || !errors.Is(err, ErrTemporary) {
			return "", err
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

var platePattern = regexp.MustCompile(`^([A-ZА-Я][0-9]{3}[A-ZА-Я]{2}[0-9]{2,3}|[A-ZА-Я]{2}[0-9]{6}|[A-ZА-Я][0-9]{4}[A-ZА-Я]{2})$`)

func firstPlate(results []Candidate) string {
	// Bound work even if an engine returns an unexpectedly large response.
	for _, c := range results[:min(len(results), 128)] {
		if !(c.Confidence >= 0.5 && c.Confidence <= 1) || len(c.Text) > 256 || !utf8.ValidString(c.Text) {
			continue
		}
		var text []rune
		for _, r := range c.Text {
			r = unicode.ToUpper(r)
			if 'A' <= r && r <= 'Z' || 'А' <= r && r <= 'Я' || '0' <= r && r <= '9' {
				text = append(text, r)
			}
		}
		if !platePattern.MatchString(string(text)) {
			continue
		}
		if len(text) >= 8 {
			return string(text[:6]) + " " + string(text[6:])
		}
		return string(text)
	}
	return ""
}
