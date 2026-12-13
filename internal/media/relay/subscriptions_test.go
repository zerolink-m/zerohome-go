package relay

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"
)

type pipeMediaItem struct {
	MediaEvent
	err error
}

type pipeMedia struct {
	items  chan pipeMediaItem
	closed chan struct{}
}

func newPipeMedia() *pipeMedia {
	return &pipeMedia{items: make(chan pipeMediaItem), closed: make(chan struct{})}
}

func (m *pipeMedia) Next(ctx context.Context) (MediaEvent, error) {
	select {
	case <-ctx.Done():
		return MediaEvent{}, ctx.Err()
	case e := <-m.items:
		return e.MediaEvent, e.err
	}
}

func (m *pipeMedia) Close() { close(m.closed) }

func startSubscriptionPipe(t *testing.T, ctx context.Context, cfg SubscriptionServer, secret string) (net.Conn, <-chan error) {
	t.Helper()
	server, client := handshakePipe(t)
	cfg.NodeID, cfg.Secret = "owner", "pipe-fixture-secret"
	done := make(chan error, 1)
	go func() { done <- cfg.Serve(ctx, server) }()
	if peer, err := ClientHandshake(client, "puller", secret); err != nil || peer != cfg.NodeID {
		t.Fatalf("handshake = %q, %v", peer, err)
	}
	if err := client.SetDeadline(time.Now().Add(pipeTestTimeout)); err != nil {
		t.Fatal(err)
	}
	return client, done
}

func sendSubscriptionFrame(t *testing.T, client net.Conn, kind uint8, ch uint16, payload []byte) {
	t.Helper()
	b, err := EncodeFrame(kind, ch, payload)
	if err != nil {
		t.Fatal(err)
	}
	writePipeBytes(t, client, b)
}

func wantSubscriptionFrame(t *testing.T, client net.Conn, kind uint8, ch uint16, payload []byte) {
	t.Helper()
	got, err := ReadFrame(client)
	checkFrame(t, got, err, Frame{Type: kind, Channel: ch, Payload: payload})
}

func awaitRelay[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case x := <-ch:
		return x
	case <-time.After(pipeTestTimeout):
		t.Fatal("timed out waiting for relay")
		var zero T
		return zero
	}
}

func publishPipeItem(t *testing.T, m *pipeMedia, item pipeMediaItem) {
	t.Helper()
	select {
	case m.items <- item:
	case <-m.closed:
		t.Fatal("media already closed")
	case <-time.After(pipeTestTimeout):
		t.Fatal("relay did not take media")
	}
}

func relayBox(kind string, data []byte) []byte {
	b := binary.BigEndian.AppendUint32(nil, uint32(len(data)+8))
	b = append(b, kind...)
	return append(b, data...)
}

func relayTestInit() []byte { return append(relayBox("ftyp", nil), relayBox("moov", nil)...) }

func relayTestFragment(fill byte, size int, delta bool) []byte {
	// trun with first_sample_flags, followed by a matching mdat.
	trun := []byte{0, 0, 0, 4, 0, 0, 0, 1, 0, 0, 0, 0}
	if delta {
		trun[9] = 1
	}
	return append(relayBox("moof", relayBox("traf", relayBox("trun", trun))), relayBox("mdat", bytes.Repeat([]byte{fill}, size))...)
}

func TestSubscriptionMultiplex(t *testing.T) {
	one, two, replacement := newPipeMedia(), newPipeMedia(), newPipeMedia()
	init := relayTestInit()
	key := relayTestFragment('k', 32, false)
	delta := relayTestFragment('d', 32, true)
	var oneOpens atomic.Int32
	cfg := SubscriptionServer{
		MaxChannels: 2,
		Owns:        func(_ context.Context, cam uint32) bool { return cam < 4 },
		OpenMedia: func(_ context.Context, cam uint32) (MediaSubscription, MediaSnapshot, error) {
			if cam == 1 {
				oneOpens.Add(1)
				return one, MediaSnapshot{Init: init, GOP: [][]byte{key, delta}, State: "connecting"}, nil
			}
			if cam == 2 {
				return two, MediaSnapshot{Init: init, State: StateOffline}, nil
			}
			return replacement, MediaSnapshot{Init: init}, nil
		},
	}
	client, done := startSubscriptionPipe(t, t.Context(), cfg, "pipe-fixture-secret")
	for _, f := range []Frame{
		{TypeSubscribe, 0, EncodeSubscribe(1)}, {TypeSubscribe, 10, []byte{1}}, {TypeSubscribe, 10, EncodeSubscribe(0)},
	} {
		sendSubscriptionFrame(t, client, f.Type, f.Channel, f.Payload)
		wantSubscriptionFrame(t, client, TypeError, f.Channel, []byte(ErrorUnknownCam))
	}
	sendSubscriptionFrame(t, client, TypeSubscribe, 10, EncodeSubscribe(99))
	wantSubscriptionFrame(t, client, TypeError, 10, []byte(ErrorNotOwner))
	if n := oneOpens.Load(); n != 0 {
		t.Fatalf("invalid requests opened camera 1: %d", n)
	}
	sendSubscriptionFrame(t, client, TypeSubscribe, 10, EncodeSubscribe(1))
	wantSubscriptionFrame(t, client, TypeState, 10, []byte(StateStarting))
	wantSubscriptionFrame(t, client, TypeInit, 10, init)
	wantSubscriptionFrame(t, client, TypeFragment, 10, key)
	wantSubscriptionFrame(t, client, TypeFragment, 10, delta)
	sendSubscriptionFrame(t, client, TypeSubscribe, 20, EncodeSubscribe(2))
	wantSubscriptionFrame(t, client, TypeState, 20, []byte(StateOffline))
	wantSubscriptionFrame(t, client, TypeInit, 20, init)
	sendSubscriptionFrame(t, client, TypeSubscribe, 30, EncodeSubscribe(3))
	wantSubscriptionFrame(t, client, TypeError, 30, []byte(ErrorUnknownCam))

	sendSubscriptionFrame(t, client, TypeReset, 10, []byte("ignored client reset"))
	ping := bytes.Repeat([]byte{0xaa}, 100)
	sendSubscriptionFrame(t, client, TypePing, 51, ping)
	wantSubscriptionFrame(t, client, TypePong, 51, ping[:64])
	publishPipeItem(t, one, pipeMediaItem{MediaEvent: MediaEvent{Data: delta, State: StateOnline}})
	wantSubscriptionFrame(t, client, TypeState, 10, []byte(StateOnline))
	wantSubscriptionFrame(t, client, TypeFragment, 10, delta)
	publishPipeItem(t, two, pipeMediaItem{MediaEvent: MediaEvent{Data: key, State: StateOffline}})
	wantSubscriptionFrame(t, client, TypeFragment, 20, key)

	sendSubscriptionFrame(t, client, TypeSubscribe, 10, EncodeSubscribe(3))
	awaitRelay(t, one.closed)
	wantSubscriptionFrame(t, client, TypeInit, 10, init)
	sendSubscriptionFrame(t, client, TypeUnsubscribe, 10, nil)
	awaitRelay(t, replacement.closed)
	publishPipeItem(t, two, pipeMediaItem{MediaEvent: MediaEvent{Data: delta}})
	wantSubscriptionFrame(t, client, TypeFragment, 20, delta)
	_ = client.Close()
	awaitRelay(t, two.closed)
	if err := awaitRelay(t, done); err != nil {
		t.Fatal(err)
	}
}

func TestSubscriptionOverflowCatchup(t *testing.T) {
	old, live := newPipeMedia(), newPipeMedia()
	init := relayTestInit()
	big := relayTestFragment('b', 172, false) // two do not fit in the queue
	key := relayTestFragment('k', 10, false)
	delta := relayTestFragment('d', 10, true)
	var opens atomic.Int32
	checked := make(chan struct{}, 10)
	cfg := SubscriptionServer{
		BufferBytes: 300,
		Owns: func(context.Context, uint32) bool {
			checked <- struct{}{}
			return true
		},
		OpenMedia: func(context.Context, uint32) (MediaSubscription, MediaSnapshot, error) {
			switch opens.Add(1) {
			case 1:
				return old, MediaSnapshot{Init: init}, nil
			case 2:
				return live, MediaSnapshot{Init: init, GOP: [][]byte{big, delta, key, delta}}, nil
			default:
				return nil, MediaSnapshot{}, errors.New("unexpected extra open")
			}
		},
	}
	client, done := startSubscriptionPipe(t, t.Context(), cfg, "pipe-fixture-secret")
	sendSubscriptionFrame(t, client, TypeSubscribe, 7, EncodeSubscribe(5))
	wantSubscriptionFrame(t, client, TypeInit, 7, init)
	// At most one frame can be in flight on an unread pipe. A fourth item
	// would block if the source hadn't already overflowed after the third.
	for i := 0; i < 3; i++ {
		select {
		case old.items <- pipeMediaItem{MediaEvent: MediaEvent{Data: big}}:
		case <-old.closed:
		case <-time.After(pipeTestTimeout):
			t.Fatal("slow peer blocked the source")
		}
	}
	awaitRelay(t, old.closed)
	for i := 0; ; i++ {
		f, err := ReadFrame(client)
		if err != nil {
			t.Fatal(err)
		}
		if f.Type == TypeReset {
			checkFrame(t, f, nil, Frame{TypeReset, 7, []byte("overflow")})
			break
		}
		checkFrame(t, f, nil, Frame{TypeFragment, 7, big})
		if i != 0 {
			t.Fatal("more than one old frame survived reset")
		}
	}
	wantSubscriptionFrame(t, client, TypeInit, 7, init)
	wantSubscriptionFrame(t, client, TypeFragment, 7, key)
	wantSubscriptionFrame(t, client, TypeFragment, 7, delta)
	sendSubscriptionFrame(t, client, TypeSubscribe, 7, EncodeSubscribe(5))
	for i := 0; i < 3; i++ {
		awaitRelay(t, checked)
	}
	publishPipeItem(t, live, pipeMediaItem{MediaEvent: MediaEvent{Data: delta}})
	wantSubscriptionFrame(t, client, TypeFragment, 7, delta)
	sendSubscriptionFrame(t, client, TypeUnsubscribe, 7, nil)
	awaitRelay(t, live.closed)
	if n := opens.Load(); n != 2 {
		t.Fatalf("opened %d subscriptions, want 2", n)
	}
	_ = client.Close()
	if err := awaitRelay(t, done); err != nil {
		t.Fatal(err)
	}
}

func TestSubscriptionResetRechecksOwnership(t *testing.T) {
	first, next := newPipeMedia(), newPipeMedia()
	init := relayTestInit()
	var owns atomic.Bool
	owns.Store(true)
	var opens atomic.Int32
	cfg := SubscriptionServer{
		Owns: func(context.Context, uint32) bool { return owns.Load() },
		OpenMedia: func(context.Context, uint32) (MediaSubscription, MediaSnapshot, error) {
			if opens.Add(1) == 1 {
				return first, MediaSnapshot{Init: init}, nil
			}
			return next, MediaSnapshot{Init: init}, nil
		},
	}
	client, done := startSubscriptionPipe(t, t.Context(), cfg, "pipe-fixture-secret")
	sendSubscriptionFrame(t, client, TypeSubscribe, 8, EncodeSubscribe(2))
	wantSubscriptionFrame(t, client, TypeInit, 8, init)
	publishPipeItem(t, first, pipeMediaItem{err: &MediaReset{Reason: "restart"}})
	wantSubscriptionFrame(t, client, TypeReset, 8, []byte("restart"))
	wantSubscriptionFrame(t, client, TypeInit, 8, init)
	awaitRelay(t, first.closed)
	owns.Store(false)
	publishPipeItem(t, next, pipeMediaItem{err: &MediaReset{Reason: "generation"}})
	wantSubscriptionFrame(t, client, TypeReset, 8, []byte(ErrorNotOwner))
	wantSubscriptionFrame(t, client, TypeError, 8, []byte(ErrorNotOwner))
	awaitRelay(t, next.closed)
	if n := opens.Load(); n != 2 {
		t.Fatalf("opened %d subscriptions, want 2", n)
	}
	_ = client.Close()
	if err := awaitRelay(t, done); err != nil {
		t.Fatal(err)
	}
}

func TestSubscriptionSkipsUnusableReplay(t *testing.T) {
	src := newPipeMedia()
	init := relayTestInit()
	key := relayTestFragment('k', 10, false)
	delta := relayTestFragment('d', 10, true)
	cfg := SubscriptionServer{
		BufferBytes: 300,
		Owns:        func(context.Context, uint32) bool { return true },
		OpenMedia: func(context.Context, uint32) (MediaSubscription, MediaSnapshot, error) {
			return src, MediaSnapshot{Init: init, GOP: [][]byte{key, relayTestFragment('b', 280, true)}}, nil
		},
	}
	client, done := startSubscriptionPipe(t, t.Context(), cfg, "pipe-fixture-secret")
	sendSubscriptionFrame(t, client, TypeSubscribe, 1, EncodeSubscribe(1))
	wantSubscriptionFrame(t, client, TypeInit, 1, init)
	publishPipeItem(t, src, pipeMediaItem{MediaEvent: MediaEvent{Data: delta}})
	publishPipeItem(t, src, pipeMediaItem{MediaEvent: MediaEvent{Data: key}})
	wantSubscriptionFrame(t, client, TypeFragment, 1, key)
	publishPipeItem(t, src, pipeMediaItem{err: io.EOF})
	awaitRelay(t, src.closed)
	sendSubscriptionFrame(t, client, TypePing, 0, nil)
	wantSubscriptionFrame(t, client, TypePong, 0, nil)
	_ = client.Close()
	if err := awaitRelay(t, done); err != nil {
		t.Fatal(err)
	}
}

func TestSubscriptionDisconnectCancelsOwnershipCheck(t *testing.T) {
	entered := make(chan struct{})
	cfg := SubscriptionServer{
		Owns: func(ctx context.Context, _ uint32) bool {
			close(entered)
			<-ctx.Done()
			return false
		},
		OpenMedia: func(context.Context, uint32) (MediaSubscription, MediaSnapshot, error) {
			panic("denied subscription opened media")
		},
	}
	client, done := startSubscriptionPipe(t, t.Context(), cfg, "pipe-fixture-secret")
	sendSubscriptionFrame(t, client, TypeSubscribe, 8, EncodeSubscribe(2))
	awaitRelay(t, entered)
	_ = client.Close()
	if err := awaitRelay(t, done); err != nil {
		t.Fatal(err)
	}
}

func TestSubscriptionIdleAndOversize(t *testing.T) {
	for _, test := range []struct {
		name string
		want error
	}{
		{"idle", os.ErrDeadlineExceeded},
		{"oversize", ErrFrameTooLarge},
		{"cancel", context.Canceled},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			src := newPipeMedia()
			init := relayTestInit()
			cfg := SubscriptionServer{
				Owns: func(context.Context, uint32) bool { return true },
				OpenMedia: func(context.Context, uint32) (MediaSubscription, MediaSnapshot, error) {
					return src, MediaSnapshot{Init: init}, nil
				},
			}
			if test.name == "idle" {
				cfg.IdleTimeout = 400 * time.Millisecond
			}
			client, done := startSubscriptionPipe(t, ctx, cfg, "pipe-fixture-secret")
			sendSubscriptionFrame(t, client, TypeSubscribe, 1, EncodeSubscribe(1))
			wantSubscriptionFrame(t, client, TypeInit, 1, init)
			switch test.name {
			case "idle":
				wantSubscriptionFrame(t, client, TypePing, 0, nil)
				sendSubscriptionFrame(t, client, TypePong, 0, nil)
				wantSubscriptionFrame(t, client, TypePing, 0, nil)
			case "oversize":
				publishPipeItem(t, src, pipeMediaItem{MediaEvent: MediaEvent{Data: make([]byte, MaxFramePayload+1)}})
			case "cancel":
				cancel()
			}
			if err := awaitRelay(t, done); !errors.Is(err, test.want) {
				t.Fatalf("Serve error = %v, want %v", err, test.want)
			}
			awaitRelay(t, src.closed)
			expectPipeEOF(t, client)
		})
	}
}

func TestSubscriptionWrongSecret(t *testing.T) {
	cfg := SubscriptionServer{
		Owns: func(context.Context, uint32) bool { panic("unauthenticated ownership check") },
		OpenMedia: func(context.Context, uint32) (MediaSubscription, MediaSnapshot, error) {
			panic("unauthenticated source open")
		},
	}
	client, done := startSubscriptionPipe(t, t.Context(), cfg, "wrong")
	wantSubscriptionFrame(t, client, TypeError, 0, []byte(ErrorUnauthorized))
	if err := awaitRelay(t, done); !errors.Is(err, ErrInvalidAuth) {
		t.Fatalf("Serve error = %v, want ErrInvalidAuth", err)
	}
	expectPipeEOF(t, client)
}
