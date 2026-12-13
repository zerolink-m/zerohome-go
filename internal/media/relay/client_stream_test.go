package relay

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

func newPipeClient(t *testing.T) (*ClientStream, net.Conn) {
	t.Helper()
	client, peer := net.Pipe()
	t.Cleanup(func() { _ = peer.Close() })
	server := make(chan error, 1)
	go func() {
		_, err := ServerHandshake(peer, "scratch-server", "scratch-key")
		server <- err
	}()
	stream, err := NewClientStream(client, "scratch-client", "scratch-key", func(conn net.Conn) error {
		if conn != client {
			return errors.New("not the scratch pipe")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stream.Close)
	if err := <-server; err != nil {
		t.Fatal(err)
	}
	if err := peer.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return stream, peer
}

func sendClientTestFrame(t *testing.T, peer net.Conn, typ uint8, channel uint16, payload []byte) {
	t.Helper()
	data, err := EncodeFrame(typ, channel, payload)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := peer.Write(data); err != nil {
		t.Fatal(err)
	}
}

func readClientTestFrame(t *testing.T, peer net.Conn, typ uint8, channel uint16, payload []byte) Frame {
	t.Helper()
	frame, err := ReadFrame(peer)
	if err != nil {
		t.Fatal(err)
	}
	// Passing channel zero for SUBSCRIBE allows callers to learn an allocated channel.
	if frame.Type != typ || (frame.Channel != channel && !(typ == TypeSubscribe && channel == 0)) || !bytes.Equal(frame.Payload, payload) {
		t.Fatalf("got type %d channel %d payload len %d; want type %d channel %d payload len %d", frame.Type, frame.Channel, len(frame.Payload), typ, channel, len(payload))
	}
	return frame
}

func subscribeClientTest(t *testing.T, c *ClientStream, peer net.Conn, camera uint32) (*ClientSubscription, uint16) {
	t.Helper()
	s, err := c.Subscribe(camera)
	if err != nil {
		t.Fatal(err)
	}
	frame := readClientTestFrame(t, peer, TypeSubscribe, 0, EncodeSubscribe(camera))
	if frame.Channel == 0 {
		t.Fatal("subscription used the control channel")
	}
	return s, frame.Channel
}

func nextClientTestFrame(t *testing.T, s *ClientSubscription) (Frame, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return s.Next(ctx)
}

func wantClientEvent(t *testing.T, s *ClientSubscription, typ uint8, channel uint16, payload string) {
	t.Helper()
	frame, err := nextClientTestFrame(t, s)
	if err != nil {
		t.Fatal(err)
	}
	if frame.Type != typ || frame.Channel != channel || string(frame.Payload) != payload {
		t.Fatalf("got type %d channel %d payload %q; want type %d channel %d payload %q", frame.Type, frame.Channel, frame.Payload, typ, channel, payload)
	}
}

func TestClientStreamMultiplex(t *testing.T) {
	c, peer := newPipeClient(t)
	a, ac := subscribeClientTest(t, c, peer, 0x12345678)
	b, bc := subscribeClientTest(t, c, peer, 77)
	if ac == bc {
		t.Fatal("subscriptions share a channel")
	}
	sendClientTestFrame(t, peer, TypeFragment, ac, []byte("before any init"))
	sendClientTestFrame(t, peer, TypeInit, 999, []byte("unknown channel"))
	sendClientTestFrame(t, peer, TypeInit, bc, []byte("B init"))
	sendClientTestFrame(t, peer, TypeInit, ac, []byte("A init"))
	sendClientTestFrame(t, peer, TypeFragment, bc, []byte("B fragment"))
	sendClientTestFrame(t, peer, TypeError, ac, []byte(ErrorUnknownCam))
	sendClientTestFrame(t, peer, TypeState, bc, []byte(StateOnline))
	sendClientTestFrame(t, peer, TypeFragment, ac, []byte("A fragment"))
	wantClientEvent(t, b, TypeInit, bc, "B init")
	wantClientEvent(t, b, TypeFragment, bc, "B fragment")
	wantClientEvent(t, b, TypeState, bc, StateOnline)
	wantClientEvent(t, a, TypeInit, ac, "A init")
	wantClientEvent(t, a, TypeError, ac, ErrorUnknownCam)
	wantClientEvent(t, a, TypeFragment, ac, "A fragment")

	a.Close()
	readClientTestFrame(t, peer, TypeUnsubscribe, ac, nil)
	a.Close()
	if _, err := nextClientTestFrame(t, a); !errors.Is(err, io.EOF) {
		t.Fatalf("closed channel: %v", err)
	}
	replacement, rc := subscribeClientTest(t, c, peer, 0x12345678)
	if rc == ac || rc == bc {
		t.Fatal("channel reused")
	}
	sendClientTestFrame(t, peer, TypeInit, ac, []byte("late old-channel init"))
	sendClientTestFrame(t, peer, TypeFragment, rc, []byte("still awaiting init"))
	sendClientTestFrame(t, peer, TypeInit, rc, []byte("replacement init"))
	wantClientEvent(t, replacement, TypeInit, rc, "replacement init")
}

func TestClientStreamReset(t *testing.T) {
	c, peer := newPipeClient(t)
	s, channel := subscribeClientTest(t, c, peer, 42)
	sendClientTestFrame(t, peer, TypeInit, channel, []byte("init 1"))
	sendClientTestFrame(t, peer, TypeFragment, channel, []byte("fragment 1"))
	for _, reason := range []string{"generation", "overflow", ErrorNotOwner} {
		sendClientTestFrame(t, peer, TypeReset, channel, []byte(reason))
		if reason == "generation" {
			readClientTestFrame(t, peer, TypeSubscribe, channel, EncodeSubscribe(42))
		}
		sendClientTestFrame(t, peer, TypeFragment, channel, []byte("stale after reset"))
		ping := bytes.Repeat([]byte("p"), 80)
		sendClientTestFrame(t, peer, TypePing, 123, ping)
		readClientTestFrame(t, peer, TypePong, 123, ping[:64]) // no other SUBSCRIBE
		if reason != ErrorNotOwner {
			sendClientTestFrame(t, peer, TypeInit, channel, []byte("next init"))
			sendClientTestFrame(t, peer, TypeFragment, channel, []byte("next fragment"))
		}
	}
	wantClientEvent(t, s, TypeInit, channel, "init 1")
	wantClientEvent(t, s, TypeFragment, channel, "fragment 1")
	for _, reason := range []string{"generation", "overflow", ErrorNotOwner} {
		wantClientEvent(t, s, TypeReset, channel, reason)
		if reason != ErrorNotOwner {
			wantClientEvent(t, s, TypeInit, channel, "next init")
			wantClientEvent(t, s, TypeFragment, channel, "next fragment")
		}
	}
	_ = peer.Close()
	if _, err := nextClientTestFrame(t, s); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF after final reset, got %v", err)
	}
}

func TestClientStreamSlowConsumer(t *testing.T) {
	for _, tc := range []struct {
		name      string
		payload   []byte
		fragments int
	}{
		{"frame budget", nil, clientMaxQueuedFrames},
		{"byte budget", make([]byte, ChannelBufferBytes/2), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, peer := newPipeClient(t)
			slow, sc := subscribeClientTest(t, c, peer, 1)
			fast, fc := subscribeClientTest(t, c, peer, 2)
			sendClientTestFrame(t, peer, TypeInit, sc, tc.payload)
			sendClientTestFrame(t, peer, TypeInit, fc, []byte("fast init"))
			for range tc.fragments {
				sendClientTestFrame(t, peer, TypeFragment, sc, tc.payload)
			}
			readClientTestFrame(t, peer, TypeUnsubscribe, sc, nil)
			sendClientTestFrame(t, peer, TypeFragment, sc, []byte("ignored"))
			sendClientTestFrame(t, peer, TypeFragment, fc, []byte("fast fragment"))
			if _, err := nextClientTestFrame(t, slow); !errors.Is(err, ErrClientOverflow) {
				t.Fatalf("expected overflow, got %v", err)
			}
			wantClientEvent(t, fast, TypeInit, fc, "fast init")
			wantClientEvent(t, fast, TypeFragment, fc, "fast fragment")
		})
	}
}

func TestClientStreamRequiresPeerVerification(t *testing.T) {
	denied := errors.New("scratch peer mismatch")
	for _, verify := range []func(net.Conn) error{nil, func(net.Conn) error { return denied }} {
		client, peer := net.Pipe()
		defer peer.Close()
		stream, err := NewClientStream(client, "scratch-client", "scratch-key", verify)
		if stream != nil || err == nil || (verify != nil && !errors.Is(err, denied)) {
			t.Fatalf("unverified transport accepted: %v, %v", stream, err)
		}
		if _, err := ReadFrame(peer); !errors.Is(err, io.EOF) {
			t.Fatalf("expected EOF without wire activity, got %v", err)
		}
	}
}

func TestClientStreamCapacity(t *testing.T) {
	c, peer := newPipeClient(t)
	first, channel := subscribeClientTest(t, c, peer, 0)
	for camera := 1; camera < clientMaxSubscriptions; camera++ {
		subscribeClientTest(t, c, peer, uint32(camera))
	}
	if _, err := c.Subscribe(99); !errors.Is(err, ErrClientCapacity) {
		t.Fatalf("expected client capacity error, got %v", err)
	}
	first.Close()
	readClientTestFrame(t, peer, TypeUnsubscribe, channel, nil)
	subscribeClientTest(t, c, peer, 99)
}

func TestClientStreamControlOverflow(t *testing.T) {
	c, peer := newPipeClient(t)
	s, _ := subscribeClientTest(t, c, peer, 1)
	ping, err := EncodeFrame(TypePing, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	// The peer never reads PONGs. A blocked writer and a full control queue
	// must not block dispatch or let control traffic accumulate indefinitely.
	if _, err := peer.Write(bytes.Repeat(ping, clientControlQueue+2)); err != nil && !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}
	if _, err := nextClientTestFrame(t, s); !errors.Is(err, ErrClientControlOverflow) {
		t.Fatalf("expected control overflow, got %v", err)
	}
}

func TestClientStreamTermination(t *testing.T) {
	t.Run("malformed frame", func(t *testing.T) {
		c, peer := newPipeClient(t)
		s, channel := subscribeClientTest(t, c, peer, 1)
		sendClientTestFrame(t, peer, TypeInit, channel, []byte("init before framing error"))
		if _, err := peer.Write([]byte{0, 0, 0, 2}); err != nil {
			t.Fatal(err)
		}
		wantClientEvent(t, s, TypeInit, channel, "init before framing error")
		if _, err := nextClientTestFrame(t, s); !errors.Is(err, ErrMalformedFrame) {
			t.Fatalf("expected malformed frame failure, got %v", err)
		}
	})
	t.Run("channel zero authorization failure", func(t *testing.T) {
		c, peer := newPipeClient(t)
		s, _ := subscribeClientTest(t, c, peer, 1)
		sendClientTestFrame(t, peer, TypeError, 0, []byte(ErrorUnauthorized))
		if _, err := nextClientTestFrame(t, s); !errors.Is(err, ErrInvalidAuth) {
			t.Fatalf("expected authorization failure, got %v", err)
		}
		if _, err := c.Subscribe(2); !errors.Is(err, ErrInvalidAuth) {
			t.Fatalf("expected terminal stream error, got %v", err)
		}
	})
	t.Run("cancellation and close", func(t *testing.T) {
		c, peer := newPipeClient(t)
		s, _ := subscribeClientTest(t, c, peer, 1)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := s.Next(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected cancellation, got %v", err)
		}
		// The peer never reads this SUBSCRIBE. Closing must unblock writes as well as reads.
		if _, err := c.Subscribe(2); err != nil {
			t.Fatal(err)
		}
		c.Close()
		if _, err := nextClientTestFrame(t, s); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("expected closed pipe, got %v", err)
		}
	})
}
