// Package ingest holds a camera's live fragments and fans them out without
// letting a slow viewer block the producer. No processes are started here.
package ingest

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"

	"github.com/zerolink-m/zerohome-go/internal/media/fmp4"
)

var (
	ErrOverflow       = errors.New("media subscriber queue overflow")
	ErrMissingInit    = errors.New("media stream has no initialization segment")
	ErrStaleProducer  = errors.New("stale media producer")
	ErrMixedProducers = errors.New("local and remote media mixed in one generation")
)

const (
	maxQueuedSegments  = 4096
	defaultBufferBytes = 16 << 20
)

type Hub struct {
	mu                        sync.Mutex
	generation                uint64
	finished                  bool   // advanced by finishGeneration, not an external Reset
	lastPublished             uint64 // generation with a complete fragment
	initialized, ended        chan struct{}
	producer                  uint8
	splitter                  fmp4.Splitter
	init                      []byte
	gop                       [][]byte
	gopBytes                  int
	gopLimit, subscriberLimit int
	subs                      map[*Subscription]struct{}
}

func New(gopLimit, subscriberLimit int) *Hub {
	if gopLimit <= 0 {
		gopLimit = defaultBufferBytes
	}
	if subscriberLimit <= 0 {
		subscriberLimit = defaultBufferBytes
	}
	return &Hub{gopLimit: gopLimit, subscriberLimit: subscriberLimit, subs: make(map[*Subscription]struct{}),
		initialized: make(chan struct{}), ended: make(chan struct{})}
}

// Generation is a snapshot, not a subscription. Ended closes synchronously on
// reset, even if a subscriber still has queued data or is blocked on output.
// Initialized closes on first init; always recheck the ID when subscribing.
type Generation struct {
	ID                 uint64
	Initialized, Ended <-chan struct{}
}

func (h *Hub) Generation() Generation {
	h.mu.Lock()
	defer h.mu.Unlock()
	return Generation{ID: h.generation, Initialized: h.initialized, Ended: h.ended}
}

// Reset ends subscriptions and obtains the generation ID for the new source.
// A process from a previous generation can no longer publish to this hub.
func (h *Hub) Reset(reason error) uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.reset(reason)
	return h.generation
}

func (h *Hub) reset(reason error) {
	close(h.ended)
	h.initialized, h.ended = make(chan struct{}), make(chan struct{})
	h.generation++
	h.finished = false
	h.producer = 0
	h.splitter = fmp4.Splitter{}
	h.init, h.gop, h.gopBytes = nil, nil, 0
	if reason == nil {
		reason = io.EOF
	}
	for sub := range h.subs {
		h.finish(sub, reason, false)
	}
}

func (h *Hub) finishGeneration(gen uint64, reason error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.generation == gen {
		h.reset(reason)
		h.finished = true
	}
}

// claimNext accepts a Runner that already called finishGeneration, but never
// takes over a replacement producer or a generation reserved by Reset.
func (h *Hub) claimNext(gen uint64) (published, ok bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.finished || h.generation != gen+1 || h.producer != 0 {
		return false, false
	}
	h.finished = false
	return h.lastPublished == gen, true
}

func (h *Hub) Feed(generation uint64, data []byte) error {
	_, err := h.feed(generation, data)
	return err
}

// feed reports whether this call published a complete media fragment. Init
// data and incomplete boxes do not count as progress for a local process.
func (h *Hub) feed(generation uint64, data []byte) (bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if generation != h.generation {
		return false, ErrStaleProducer
	}
	if h.producer == 2 {
		return false, ErrMixedProducers
	}
	h.producer = 1
	fragments, err := h.splitter.Feed(data)
	if err != nil {
		h.reset(err)
		return false, err
	}
	if h.init == nil {
		init, ready := h.splitter.Init()
		if !ready {
			return false, nil
		}
		if len(init) == 0 {
			h.reset(ErrMissingInit)
			return false, ErrMissingInit
		}
		close(h.initialized)
		h.init = init
		for sub := range h.subs {
			h.push(sub, init)
		}
	}
	for _, fragment := range fragments {
		h.publish(fragment)
	}
	return len(fragments) != 0, nil
}

// FeedRemote accepts complete segments from an authorized upstream relay.
// Local and remote sources must use separate generations.
func (h *Hub) FeedRemote(generation uint64, init, fragment []byte) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if generation != h.generation {
		return ErrStaleProducer
	}
	if h.producer == 1 {
		return ErrMixedProducers
	}
	h.producer = 2
	if len(init) > fmp4.MaxInitBytes || len(fragment) > fmp4.MaxFragmentBytes {
		h.reset(fmp4.ErrFragmentTooLarge)
		return fmp4.ErrFragmentTooLarge
	}
	if len(init) != 0 && !bytes.Equal(init, h.init) {
		if h.init == nil {
			close(h.initialized)
		}
		h.init = bytes.Clone(init)
		h.gop, h.gopBytes = nil, 0
		for sub := range h.subs {
			h.push(sub, h.init)
		}
	}
	if len(fragment) != 0 && h.init != nil {
		h.publish(bytes.Clone(fragment))
	}
	return nil
}

func (h *Hub) publish(fragment []byte) {
	h.lastPublished = h.generation
	if !fmp4.StartsWithNonSync(fragment) || len(h.gop) == 0 {
		h.gop = nil
		h.gopBytes = 0
	}
	h.gop = append(h.gop, fragment)
	h.gopBytes += len(fragment)
	for len(h.gop) > 1 && (h.gopBytes > h.gopLimit || len(h.gop) > maxQueuedSegments) {
		h.gopBytes -= len(h.gop[0])
		h.gop[0] = nil
		h.gop = h.gop[1:]
	}
	for sub := range h.subs {
		h.push(sub, fragment)
	}
}

func (h *Hub) Subscribe(replay bool) *Subscription {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.subscribe(replay)
}

// SubscribeGeneration replays the current media only if generation is still
// active, instead of subscribing to a new producer after a reset.
func (h *Hub) SubscribeGeneration(generation uint64) (*Subscription, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.generation != generation {
		return nil, false
	}
	return h.subscribe(true), true
}

// SubscribeLiveGeneration sends the init segment and future fragments only.
// Analytics must not treat a cached GOP of unknown age as a fresh observation.
// Decoding may have to wait for the next keyframe.
func (h *Hub) SubscribeLiveGeneration(generation uint64) (*Subscription, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.generation != generation {
		return nil, false
	}
	s := h.subscribe(false)
	if h.init != nil {
		h.push(s, h.init)
	}
	return s, true
}

func (h *Hub) subscribe(replay bool) *Subscription {
	s := &Subscription{hub: h, ready: make(chan struct{}, 1)}
	h.subs[s] = struct{}{}
	if replay && h.init != nil {
		h.push(s, h.init)
		for _, fragment := range h.gop {
			h.push(s, fragment)
		}
	}
	return s
}

func (h *Hub) Viewers() int { h.mu.Lock(); defer h.mu.Unlock(); return len(h.subs) }

// Subscription.Next waits for a fragment or the caller's context. Call Close
// when done; one subscription normally has one reader.
type Subscription struct {
	hub    *Hub
	ready  chan struct{}
	queue  [][]byte
	queued int
	closed error
}

func (h *Hub) push(s *Subscription, b []byte) {
	if s.closed != nil {
		return
	}
	if len(b) > h.subscriberLimit-s.queued || len(s.queue) == maxQueuedSegments {
		h.finish(s, ErrOverflow, true)
		return
	}
	s.queued += len(b)
	s.queue = append(s.queue, b)
	select {
	case s.ready <- struct{}{}:
	default:
	}
}

func (h *Hub) finish(s *Subscription, err error, discard bool) {
	if discard {
		s.queue = nil
		s.queued = 0
	}
	if s.closed != nil {
		return
	}
	s.closed = err
	delete(h.subs, s)
	close(s.ready)
}

// Err reports the terminal reason without draining queued fragments.
func (s *Subscription) Err() error {
	s.hub.mu.Lock()
	defer s.hub.mu.Unlock()
	return s.closed
}

func (s *Subscription) Close() {
	s.hub.mu.Lock()
	defer s.hub.mu.Unlock()
	s.hub.finish(s, io.EOF, true)
}

func (s *Subscription) Next(ctx context.Context) ([]byte, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s.hub.mu.Lock()
		if len(s.queue) > 0 {
			b := s.queue[0]
			s.queue[0] = nil
			s.queue = s.queue[1:]
			s.queued -= len(b)
			s.hub.mu.Unlock()
			return bytes.Clone(b), nil
		}
		err := s.closed
		s.hub.mu.Unlock()
		if err != nil {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.ready:
		}
	}
}
