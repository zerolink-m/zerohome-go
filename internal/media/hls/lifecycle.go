// Package hls tracks the playlist and segment lifecycle of a local live MPEG-TS
// stream. It does not start producers, open files, or handle HTTP requests.
package hls

import (
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"sync"
)

var (
	ErrActive            = errors.New("hls: run already active")
	ErrInactive          = errors.New("hls: run no longer active")
	ErrSequenceExhausted = errors.New("hls: media sequence exhausted")
	ErrStalePlaylist     = errors.New("hls: playlist moved backwards")
	ErrInvalidPlaylist   = errors.New("hls: invalid producer playlist")
)

// Timeline tracks one camera across producer restarts. Its methods and those
// of its Runs may be called concurrently. A Timeline must not be copied.
// Keep it for the lifetime of the camera's live stream identity.
type Timeline struct {
	mu       sync.Mutex
	window   int
	retain   int
	nonce    string
	active   *Run
	next     uint64
	epoch    uint64
	first    uint64
	playlist string
	names    []string // oldest to newest; only current-run segments
}

// New creates a timeline. window is the maximum live playlist size; retain is
// the total number of published segment names to keep, including the playlist.
func New(window, retain int) (*Timeline, error) {
	if window <= 0 || retain < window {
		return nil, errors.New("hls: require 0 < window <= retain")
	}
	return &Timeline{window: window, retain: retain, nonce: rand.Text()}, nil
}

// Run identifies a single producer. A stopped Run cannot publish into a later
// run, even if a delayed producer update arrives after a restart.
type Run struct {
	timeline *Timeline
	start    uint64
	epoch    uint64
	stamp    string
}

// Start reserves a new run at the next media sequence. Stop the previous run
// first. A new run has no playlist until its first successful Publish.
func (t *Timeline) Start() (*Run, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.active != nil {
		return nil, ErrActive
	}
	if t.next == math.MaxUint64 {
		return nil, ErrSequenceExhausted
	}
	r := &Run{timeline: t, start: t.next, epoch: t.epoch, stamp: t.nonce + "-" + strconv.FormatUint(t.epoch, 10)}
	t.active = r
	return r, nil
}

// StartSequence is the first sequence number to give the producer.
func (r *Run) StartSequence() uint64 { return r.start }

// SegmentPattern is a basename template for a producer that substitutes %d
// with the media sequence. Each run has a distinct cache namespace.
func (r *Run) SegmentPattern() string { return "seg_%d_" + r.stamp + ".ts" }

func (r *Run) segmentName(seq uint64) string { return fmt.Sprintf(r.SegmentPattern(), seq) }

// Publish accepts a complete live producer snapshot with finished segments.
// It returns previously published names evicted from retention and safe for
// the caller to remove. A rejected snapshot changes neither counters nor
// retention. Skipped snapshots are allowed; unobserved files are not tracked.
func (r *Run) Publish(text string) (evicted []string, err error) {
	t := r.timeline
	p, err := r.parse(text, t.window)
	if err != nil {
		return nil, err
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.active != r {
		return nil, ErrInactive
	}
	if t.playlist != "" && (p.first < t.first || p.next < t.next) {
		return nil, ErrStalePlaylist
	}

	// A snapshot can overlap the last one or jump ahead. Append only new
	// names so repeated polling never consumes more of the retention budget.
	newNames := p.names
	if p.first < t.next {
		newNames = newNames[t.next-p.first:]
	}
	if len(newNames) > t.retain-len(t.names) {
		drop := len(newNames) - (t.retain - len(t.names))
		evicted = slices.Clone(t.names[:drop])
		clear(t.names[:drop])
		t.names = t.names[drop:]
	}
	t.names = append(t.names, newNames...)
	t.first, t.next, t.playlist = p.first, p.next, p.render(r)
	return evicted, nil
}

// Stop invalidates the run and returns all its remaining retained names for
// cleanup. It is idempotent and cannot stop a later run. A run with no accepted
// playlist still consumes one sequence number, as in the pinned lifecycle.
func (r *Run) Stop() (removed []string) {
	t := r.timeline
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.active != r {
		return nil
	}
	t.next = max(t.next, r.start+1)
	t.epoch++
	removed = t.names
	t.active, t.playlist, t.names = nil, "", nil
	return removed
}

// Playlist returns the latest rendered live playlist, or an empty string
// before a run has published or after it stops.
func (t *Timeline) Playlist() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.playlist
}

// HasSegment reports whether name exactly matches a retained, published
// basename. Pass a decoded path component, not a URL; do not clean or decode
// it again. The caller must handle concurrent eviction and safe file opens.
func (t *Timeline) HasSegment(name string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.Contains(t.names, name)
}
