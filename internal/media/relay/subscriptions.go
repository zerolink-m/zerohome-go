package relay

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/fmp4"
)

const (
	defaultRelayIdleTimeout = 20 * time.Second
	defaultRelayChannels    = 32
	maxRelayQueuedFrames    = 4096
	relayControlLimit       = 64
	relayFrameOverhead      = framePrefixSize + frameHeaderSize
)

// MediaSnapshot describes the current stream at the point where a live
// subscription starts. Init and each item in GOP are complete fMP4 units.
// A source must take the snapshot and attach the live subscription atomically
// so an item cannot be missed or delivered twice across the boundary.
type MediaSnapshot struct {
	Init  []byte
	GOP   [][]byte
	State string
}

// MediaEvent carries a complete init segment (starting with ftyp) or a
// complete fragment, and optionally the current camera state.
type MediaEvent struct {
	Data  []byte
	State string
}

// MediaReset returned by Next requests a source restart. io.EOF instead ends
// the subscription without a RESET. Unexpected Next errors use reason "reset".
type MediaReset struct{ Reason string }

func (r *MediaReset) Error() string { return r.Reason }

// MediaSubscription has one reader. Next must unblock on context cancellation;
// Close releases the subscription and must not block. Event bytes must remain
// valid until the next call to Next (or Close).
type MediaSubscription interface {
	Next(context.Context) (MediaEvent, error)
	Close()
}

// SubscriptionServer serves the multiplex protocol from the pinned Python
// media_server.py (2d9667fa5862e34a8cf7240a017bc40a61cc5a61), without listening
// or opening any sockets. Configure it before use; callbacks must be safe for
// concurrent calls and promptly honor context cancellation.
type SubscriptionServer struct {
	NodeID string
	Secret string

	// Owns must verify the live lease AND the generation being served locally.
	// It is checked before each subscribe and before reopening after a reset.
	Owns func(ctx context.Context, cameraID uint32) bool
	// OpenMedia returns a live subscription and immutable snapshot for an
	// authorized camera. The source must not attach to an unowned generation
	// if it changes after Owns succeeds, and must end the stream with a
	// MediaReset when the served generation is invalidated. On success the
	// server owns and closes the subscription.
	OpenMedia func(ctx context.Context, cameraID uint32) (MediaSubscription, MediaSnapshot, error)

	// Zero selects the default. BufferBytes bounds queued wire bytes per
	// channel, excluding the single frame being written for the connection.
	BufferBytes int           // 256 through ChannelBufferBytes; default ChannelBufferBytes
	MaxChannels int           // default 32
	IdleTimeout time.Duration // default 20s, based on receipt of complete frames
}

// Serve takes ownership of conn and closes it on return, including on failure.
// A clean peer disconnect returns nil; cancellation returns the context cause.
// The existing handshake requires a nonblank secret. Use only a trusted
// transport: the handshake does not authenticate the server or encrypt media.
func (s SubscriptionServer) Serve(parent context.Context, conn net.Conn) error {
	if conn == nil {
		return errors.New("relay requires a connection")
	}
	defer conn.Close()
	if s.BufferBytes == 0 {
		s.BufferBytes = ChannelBufferBytes
	}
	if s.MaxChannels == 0 {
		s.MaxChannels = defaultRelayChannels
	}
	if s.IdleTimeout == 0 {
		s.IdleTimeout = defaultRelayIdleTimeout
	}
	if s.Owns == nil || s.OpenMedia == nil || s.BufferBytes < 256 || s.BufferBytes > ChannelBufferBytes ||
		s.MaxChannels < 1 || s.MaxChannels > 65535 || s.IdleTimeout < 0 {
		return errors.New("invalid relay subscription server configuration")
	}

	ctx, cancel := context.WithCancelCause(parent)
	stopClose := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopClose()
	defer cancel(nil)
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if _, err := ServerHandshake(conn, s.NodeID, s.Secret); err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return err
	}

	r := &subscriptionConn{cfg: s, ctx: ctx, stop: cancel, wake: make(chan struct{}, 1), channels: make(map[uint16]*relayChannel)}
	incoming := make(chan Frame, relayControlLimit)
	var ioTasks sync.WaitGroup
	ioTasks.Go(func() { r.read(conn, incoming) })
	ioTasks.Go(func() { r.write(conn) })
	ticker := time.NewTicker(max(s.IdleTimeout/2, 50*time.Millisecond))
	defer ticker.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case <-ticker.C:
			r.controlFrame(TypePing, 0, nil)
		case f := <-incoming:
			if ctx.Err() == nil {
				r.handle(f)
			}
		}
	}
	_ = conn.Close()
	ioTasks.Wait()
	for _, ch := range r.channels {
		<-ch.done
	}
	cause := context.Cause(ctx)
	if parent.Err() != nil {
		return context.Cause(parent)
	}
	if errors.Is(cause, io.EOF) || errors.Is(cause, io.ErrClosedPipe) {
		return nil
	}
	return cause
}

type subscriptionConn struct {
	cfg  SubscriptionServer
	ctx  context.Context
	stop context.CancelCauseFunc
	wake chan struct{}

	mu       sync.Mutex
	channels map[uint16]*relayChannel
	order    list.List // round robin over channels, control frames go first
	controls [][]byte
}

type relayChannel struct {
	id     uint16
	camera uint32
	cancel context.CancelFunc
	done   chan struct{}
	entry  *list.Element

	// Protected by subscriptionConn.mu.
	queue      [][]byte
	bytes      int
	ended      bool
	catchingUp bool           // suppress a redundant SUBSCRIBE after overflow
	producer   *boundProducer // fence queued media even before Next wakes
}

func (r *subscriptionConn) read(conn net.Conn, incoming chan<- Frame) {
	for r.ctx.Err() == nil {
		if err := conn.SetReadDeadline(time.Now().Add(r.cfg.IdleTimeout)); err != nil {
			r.stop(err)
			return
		}
		f, err := ReadFrame(conn)
		if err != nil {
			r.stop(err)
			return
		}
		// Handle inexpensive controls here so ping/pong is independent of Owns.
		switch f.Type {
		case TypePing:
			r.controlFrame(TypePong, f.Channel, f.Payload[:min(len(f.Payload), 64)])
		case TypeSubscribe, TypeUnsubscribe:
			if f.Type != TypeSubscribe || len(f.Payload) != 4 {
				f.Payload = nil // don't retain discarded bodies in the request queue
			}
			// Bound pending requests without blocking detection of a disconnect.
			select {
			case incoming <- f:
			case <-r.ctx.Done():
				return
			default:
				r.stop(errors.New("relay input queue full"))
				return
			}
			// PONG, HELLO, and other client frames have no subscription effect.
		}
	}
}

func (r *subscriptionConn) write(conn net.Conn) {
	for r.ctx.Err() == nil {
		b := r.pop()
		if b == nil {
			select {
			case <-r.ctx.Done():
			case <-r.wake:
			}
			continue
		}
		err := conn.SetWriteDeadline(time.Now().Add(r.cfg.IdleTimeout))
		if err == nil {
			var n int
			n, err = conn.Write(b)
			if err == nil && n != len(b) {
				err = io.ErrShortWrite
			}
		}
		if err != nil {
			r.stop(err)
			return
		}
	}
}

func (r *subscriptionConn) signal() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

func (r *subscriptionConn) pop() []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.controls) > 0 {
		return popRelayFrame(&r.controls)
	}
	for n := r.order.Len(); n > 0; n-- {
		e := r.order.Front()
		ch := e.Value.(*relayChannel)
		if len(ch.queue) == 0 && ch.ended {
			r.remove(ch)
			continue
		}
		r.order.MoveToBack(e)
		if len(ch.queue) > 0 {
			if ch.producer != nil && !ch.producer.valid() {
				ch.queue, ch.bytes = nil, 0
				continue
			}
			b := popRelayFrame(&ch.queue)
			ch.bytes -= len(b)
			return b
		}
	}
	return nil
}

func popRelayFrame(queue *[][]byte) []byte {
	b := (*queue)[0]
	(*queue)[0] = nil
	*queue = (*queue)[1:]
	return b
}

func (r *subscriptionConn) controlFrame(kind uint8, channel uint16, payload []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.controls) == relayControlLimit {
		r.stop(errors.New("relay control queue full"))
		return
	}
	b, _ := EncodeFrame(kind, channel, payload) // all control payloads are short
	r.controls = append(r.controls, b)
	r.signal()
}

// remove must be called under mu. A frame already in Write cannot be recalled.
func (r *subscriptionConn) remove(ch *relayChannel) {
	delete(r.channels, ch.id)
	r.order.Remove(ch.entry)
	ch.queue = nil
	ch.bytes = 0
}

func (r *subscriptionConn) stopChannel(id uint16) {
	r.mu.Lock()
	ch := r.channels[id]
	if ch != nil {
		ch.cancel()
		r.remove(ch)
	}
	r.mu.Unlock()
	if ch != nil {
		<-ch.done
	}
}

func (r *subscriptionConn) handle(f Frame) {
	if f.Type == TypeUnsubscribe {
		r.stopChannel(f.Channel)
		return
	}
	cam, err := DecodeSubscribe(f.Payload)
	if err != nil || f.Channel == 0 || cam == 0 {
		r.controlFrame(TypeError, f.Channel, []byte(ErrorUnknownCam))
		return
	}
	if !r.cfg.Owns(r.ctx, cam) {
		r.mu.Lock()
		old := r.channels[f.Channel]
		r.mu.Unlock()
		if old != nil && old.camera == cam {
			r.stopChannel(f.Channel)
		}
		r.controlFrame(TypeError, f.Channel, []byte(ErrorNotOwner))
		return
	}
	r.mu.Lock()
	old := r.channels[f.Channel]
	keep := old != nil && old.camera == cam && old.catchingUp && !old.ended
	full := old == nil && len(r.channels) >= r.cfg.MaxChannels
	r.mu.Unlock()
	if keep {
		return
	}
	if full {
		r.controlFrame(TypeError, f.Channel, []byte(ErrorUnknownCam))
		return
	}
	r.stopChannel(f.Channel)
	if r.ctx.Err() != nil {
		return
	}
	ctx, cancel := context.WithCancel(r.ctx)
	ch := &relayChannel{id: f.Channel, camera: cam, cancel: cancel, done: make(chan struct{})}
	r.mu.Lock()
	r.channels[ch.id] = ch
	ch.entry = r.order.PushBack(ch)
	r.mu.Unlock()
	go r.pump(ctx, ch)
}

func (r *subscriptionConn) pump(ctx context.Context, ch *relayChannel) {
	defer func() {
		ch.cancel()
		r.mu.Lock()
		ch.ended = true
		close(ch.done)
		r.mu.Unlock()
		r.signal()
	}()

	var reason string
	var retryAfter time.Time
	for ctx.Err() == nil {
		if reason != "" && !r.cfg.Owns(ctx, ch.camera) {
			r.reset(ctx, ch, ErrorNotOwner, true)
			return
		}
		if reason != "" {
			r.reset(ctx, ch, reason, false)
		}
		if ctx.Err() != nil {
			return
		}
		sub, snapshot, err := r.cfg.OpenMedia(ctx, ch.camera)
		if err != nil || sub == nil {
			if errors.Is(err, errNotOwner) {
				r.reset(ctx, ch, ErrorNotOwner, true)
				return
			}
			r.mu.Lock()
			if ctx.Err() == nil {
				r.enqueue(ch, TypeError, []byte(ErrorUnknownCam))
			}
			r.mu.Unlock()
			return
		}
		reason = r.stream(ctx, ch, sub, snapshot)
		if reason != "" {
			// Drop stale media before an ownership callback can block. An
			// already in-flight frame still completes before the RESET.
			r.mu.Lock()
			ch.queue, ch.bytes = nil, 0
			// Hub replay arrives through Next. Allow one immediate recovery,
			// but never spin reopening a GOP larger than the wire queue.
			if ch.producer != nil && reason == "overflow" && ch.producer.valid() {
				if time.Now().Before(retryAfter) {
					r.enqueue(ch, TypeReset, []byte("overflow"))
					r.enqueue(ch, TypeError, []byte("overflow"))
					reason = ""
				}
				retryAfter = time.Now().Add(time.Second)
			}
			ch.producer = nil
			r.mu.Unlock()
		}
		sub.Close()
		if reason == "" {
			return
		}
	}
}

func (r *subscriptionConn) reset(ctx context.Context, ch *relayChannel, reason string, denied bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if ctx.Err() != nil {
		return
	}
	ch.queue, ch.bytes = nil, 0
	ch.catchingUp = reason == "overflow"
	reason = strings.ToValidUTF8(reason, "�")
	r.enqueue(ch, TypeReset, []byte(reason[:min(len(reason), 200)]))
	if denied {
		r.enqueue(ch, TypeError, []byte(ErrorNotOwner))
	}
}

func (r *subscriptionConn) stream(ctx context.Context, ch *relayChannel, sub MediaSubscription, snap MediaSnapshot) string {
	var state string
	var haveInit, haveSync bool
	r.mu.Lock()
	if ctx.Err() == nil {
		if s, ok := sub.(*producerSubscription); ok {
			ch.producer = s.producer
		}
		state = relayWireState(snap.State)
		if state != "" {
			r.enqueue(ch, TypeState, []byte(state))
		}
		if len(snap.Init) != 0 && r.validPayload(snap.Init) && r.fits(ch, len(snap.Init)) {
			r.enqueue(ch, TypeInit, snap.Init)
			haveInit = true
			haveSync = r.replayGOP(ch, snap.GOP)
		}
	}
	r.mu.Unlock()
	// Do not retain a snapshot for the lifetime of a live subscription.
	snap = MediaSnapshot{}

	for ctx.Err() == nil {
		e, err := sub.Next(ctx)
		if ctx.Err() != nil || errors.Is(err, io.EOF) {
			return ""
		}
		if err != nil {
			var reset *MediaReset
			if errors.As(err, &reset) && reset.Reason != "" {
				return reset.Reason
			}
			return "reset"
		}
		var kind uint8
		if len(e.Data) != 0 {
			if !r.validPayload(e.Data) {
				return ""
			}
			switch {
			case len(e.Data) >= 8 && string(e.Data[4:8]) == "ftyp":
				kind, haveInit, haveSync = TypeInit, true, false
			case haveInit && (haveSync || !fmp4.StartsWithNonSync(e.Data)):
				kind, haveSync = TypeFragment, true
			}
		}
		r.mu.Lock()
		if ctx.Err() != nil {
			r.mu.Unlock()
			return ""
		}
		wire := relayWireState(e.State)
		if wire != "" && wire != state {
			if !r.fits(ch, len(wire)) {
				r.mu.Unlock()
				return "overflow"
			}
			state = wire
			r.enqueue(ch, TypeState, []byte(wire))
		}
		if kind != 0 {
			if !r.fits(ch, len(e.Data)) {
				r.mu.Unlock()
				return "overflow"
			}
			r.enqueue(ch, kind, e.Data)
		}
		r.mu.Unlock()
	}
	return ""
}

// replayGOP queues only a complete suffix starting at the latest keyframe, or
// nothing if that suffix won't fit. Never follow a partial GOP with live deltas.
func (r *subscriptionConn) replayGOP(ch *relayChannel, gop [][]byte) bool {
	budget := r.cfg.BufferBytes - ch.bytes
	for i := len(gop) - 1; i >= 0; i-- {
		frag := gop[i]
		if !r.validPayload(frag) || len(frag) == 0 || len(frag)+relayFrameOverhead > budget ||
			len(gop)-i > maxRelayQueuedFrames-len(ch.queue) {
			return false
		}
		budget -= len(frag) + relayFrameOverhead
		if !fmp4.StartsWithNonSync(frag) {
			for _, part := range gop[i:] {
				r.enqueue(ch, TypeFragment, part)
			}
			return true
		}
	}
	return false
}

func (r *subscriptionConn) validPayload(data []byte) bool {
	if len(data) > MaxFramePayload {
		r.stop(fmt.Errorf("%w: relay media payload length %d", ErrFrameTooLarge, len(data)))
		return false
	}
	return true
}

func (r *subscriptionConn) fits(ch *relayChannel, size int) bool {
	return len(ch.queue) < maxRelayQueuedFrames && size+relayFrameOverhead <= r.cfg.BufferBytes-ch.bytes
}

func (r *subscriptionConn) enqueue(ch *relayChannel, kind uint8, payload []byte) {
	b, _ := EncodeFrame(kind, ch.id, payload) // sizing checked before enqueue
	ch.queue = append(ch.queue, b)
	ch.bytes += len(b)
	r.signal()
}

func relayWireState(state string) string {
	switch state {
	case "connecting", StateStarting:
		return StateStarting
	case StateOnline, StateOffline:
		return state
	default:
		return ""
	}
}
