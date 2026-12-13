package relay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	clientMaxSubscriptions = 16
	clientMaxQueuedFrames  = 256
	clientControlQueue     = 64
	clientWriteTimeout     = 10 * time.Second
)

var (
	ErrClientCapacity        = errors.New("relay client channel capacity exhausted")
	ErrClientOverflow        = errors.New("relay client channel queue overflow")
	ErrClientControlOverflow = errors.New("relay client control queue overflow")
)

// ClientStream is the receive side of one v1 relay connection. It is intended
// for scratch use; it does not dial, reconnect, schedule keepalives, or publish
// media into ingest. Close it when done.
type ClientStream struct {
	conn net.Conn
	out  chan Frame
	done chan struct{}
	wg   sync.WaitGroup

	mu   sync.Mutex // protects the stream and all subscription state
	err  error
	last uint16
	subs map[uint16]*ClientSubscription
}

// NewClientStream takes exclusive ownership of an already-connected transport,
// including on failure. verifyPeer must establish that it is safe to send the
// shared-secret response and accept media on this transport, for example by
// checking an authenticated transport or an isolated scratch endpoint. It is
// called before any protocol I/O. Relay v1 HELLO does not authenticate the
// server, protect media, or acknowledge acceptance of the client's response.
func NewClientStream(conn net.Conn, nodeID, secret string, verifyPeer func(net.Conn) error) (*ClientStream, error) {
	if conn == nil {
		return nil, errors.New("relay client requires a connection")
	}
	if verifyPeer == nil {
		_ = conn.Close()
		return nil, errors.New("relay client requires prior peer verification")
	}
	if err := verifyPeer(conn); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("verify relay peer: %w", err)
	}
	if _, err := ClientHandshake(conn, nodeID, secret); err != nil {
		return nil, err // handshake closes conn on failure
	}
	c := &ClientStream{
		conn: conn, out: make(chan Frame, clientControlQueue), done: make(chan struct{}),
		subs: make(map[uint16]*ClientSubscription),
	}
	c.wg.Add(2)
	go c.readLoop()
	go c.writeLoop()
	return c, nil
}

// Subscribe queues a SUBSCRIBE for cameraID and returns its local stream. It
// does not wait for a remote response. Channels are never reused on the same
// connection, so late frames from a closed subscription cannot reach a new one.
func (c *ClientStream) Subscribe(cameraID uint32) (*ClientSubscription, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return nil, c.err
	}
	if len(c.subs) >= clientMaxSubscriptions || c.last == 0xffff {
		return nil, ErrClientCapacity
	}
	channel := c.last + 1
	if err := c.sendLocked(Frame{Type: TypeSubscribe, Channel: channel, Payload: EncodeSubscribe(cameraID)}); err != nil {
		return nil, err
	}
	s := &ClientSubscription{client: c, channel: channel, cameraID: cameraID, ready: make(chan struct{}, 1)}
	c.last = channel
	c.subs[channel] = s
	return s, nil
}

// Close closes the owned connection and waits for both I/O loops to exit.
func (c *ClientStream) Close() {
	c.stop(io.ErrClosedPipe, true)
	c.wg.Wait()
}

// ClientSubscription receives ordered INIT, FRAG, RESET, STATE and ERROR
// frames for a camera. Close it when no longer consuming it.
type ClientSubscription struct {
	client   *ClientStream
	channel  uint16
	cameraID uint32
	ready    chan struct{}
	hasInit  bool
	queue    []Frame
	bytes    int
	err      error
}

// Next waits for a frame, a terminal error, or context cancellation. Use one
// reader per subscription. The returned payload belongs to the caller. For
// RESET, STATE and ERROR it is normalized UTF-8 text with the v1 length limits.
// RESET precedes the next generation's INIT in this stream; an ingest adapter
// must reset its generation before feeding that INIT and its fragments.
func (s *ClientSubscription) Next(ctx context.Context) (Frame, error) {
	for {
		if err := ctx.Err(); err != nil {
			return Frame{}, err
		}
		s.client.mu.Lock()
		if len(s.queue) > 0 {
			frame := s.queue[0]
			s.queue[0] = Frame{}
			s.queue = s.queue[1:]
			s.bytes -= len(frame.Payload) + frameHeaderSize
			s.client.mu.Unlock()
			return frame, nil
		}
		err := s.err
		s.client.mu.Unlock()
		if err != nil {
			return Frame{}, err
		}
		select {
		case <-ctx.Done():
			return Frame{}, ctx.Err()
		case <-s.ready:
		}
	}
}

// Close drops pending media and queues an UNSUBSCRIBE if still subscribed.
func (s *ClientSubscription) Close() {
	c := s.client
	c.mu.Lock()
	err := c.finishLocked(s, io.EOF, true, true)
	c.mu.Unlock()
	if err != nil {
		c.stop(err, false)
	}
}

func (c *ClientStream) sendLocked(frame Frame) error {
	select {
	case c.out <- frame:
		return nil
	default:
		return ErrClientControlOverflow
	}
}

func (c *ClientStream) finishLocked(s *ClientSubscription, err error, discard, unsubscribe bool) error {
	if discard {
		s.queue, s.bytes = nil, 0
	}
	if s.err != nil {
		return nil
	}
	s.err = err
	delete(c.subs, s.channel)
	close(s.ready)
	if unsubscribe {
		return c.sendLocked(Frame{Type: TypeUnsubscribe, Channel: s.channel})
	}
	return nil
}

func (c *ClientStream) stop(err error, discard bool) {
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		return
	}
	c.err = err
	for _, s := range c.subs {
		_ = c.finishLocked(s, err, discard, false)
	}
	close(c.done)
	c.mu.Unlock()
	_ = c.conn.Close()
}

func (c *ClientStream) readLoop() {
	defer c.wg.Done()
	for {
		frame, err := ReadFrame(c.conn)
		if err == nil {
			err = c.dispatch(frame)
		}
		if err != nil {
			c.stop(err, false)
			return
		}
	}
}

func (c *ClientStream) writeLoop() {
	defer c.wg.Done()
	for {
		select {
		case <-c.done:
			return
		case frame := <-c.out:
			if err := c.write(frame); err != nil {
				c.stop(fmt.Errorf("write relay control frame: %w", err), false)
				return
			}
		}
	}
}

func (c *ClientStream) write(frame Frame) error {
	data, err := EncodeFrame(frame.Type, frame.Channel, frame.Payload)
	if err != nil {
		return err
	}
	if err := c.conn.SetWriteDeadline(time.Now().Add(clientWriteTimeout)); err != nil {
		return err
	}
	n, err := c.conn.Write(data)
	if err == nil && n != len(data) {
		return io.ErrShortWrite
	}
	return err
}

func (c *ClientStream) dispatch(frame Frame) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return c.err
	}
	if frame.Type == TypePing {
		// Copy the short reply rather than retaining a potentially large frame.
		return c.sendLocked(Frame{Type: TypePong, Channel: frame.Channel, Payload: append([]byte(nil), frame.Payload[:min(64, len(frame.Payload))]...)})
	}
	if frame.Channel == 0 && frame.Type == TypeError {
		reason := clientText(frame.Payload, 64)
		if string(reason) == ErrorUnauthorized {
			return fmt.Errorf("%w: %s", ErrInvalidAuth, reason)
		}
		return fmt.Errorf("relay peer error: %q", reason)
	}
	s := c.subs[frame.Channel]
	if s == nil {
		return nil
	}
	resubscribe := false
	switch frame.Type {
	case TypeInit:
		s.hasInit = true
	case TypeFragment:
		if !s.hasInit {
			return nil
		}
	case TypeReset:
		s.hasInit = false
		frame.Payload = clientText(frame.Payload, 200)
		switch string(frame.Payload) {
		case ErrorNotOwner, "overflow":
		default:
			resubscribe = true
		}
	case TypeState:
		frame.Payload = clientText(frame.Payload, 32)
	case TypeError:
		frame.Payload = clientText(frame.Payload, 64)
	default:
		return nil
	}
	size := len(frame.Payload) + frameHeaderSize
	if size > ChannelBufferBytes-s.bytes || len(s.queue) >= clientMaxQueuedFrames {
		return c.finishLocked(s, ErrClientOverflow, true, true)
	}
	s.bytes += size
	s.queue = append(s.queue, frame)
	select {
	case s.ready <- struct{}{}:
	default:
	}
	if resubscribe {
		return c.sendLocked(Frame{Type: TypeSubscribe, Channel: s.channel, Payload: EncodeSubscribe(s.cameraID)})
	}
	return nil
}

func clientText(raw []byte, maxRunes int) []byte {
	// Each decoded rune consumes at most UTFMax input bytes, even when Python
	// replaces a malformed prefix. Do not copy/decode the rest of a big frame.
	text := pythonUTF8Replace(raw[:min(len(raw), maxRunes*utf8.UTFMax)])
	for i := range text {
		if maxRunes == 0 {
			return []byte(text[:i])
		}
		maxRunes--
	}
	return []byte(text)
}
