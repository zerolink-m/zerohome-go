package relay

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"
)

const pipeTestTimeout = 2 * time.Second

type handshakeResult struct {
	peer string
	err  error
}

func startPipeHandshake(f func() (string, error)) <-chan handshakeResult {
	result := make(chan handshakeResult, 1)
	go func() {
		peer, err := f()
		result <- handshakeResult{peer, err}
	}()
	return result
}

func awaitPipeHandshake(t *testing.T, result <-chan handshakeResult) handshakeResult {
	t.Helper()
	select {
	case r := <-result:
		return r
	case <-time.After(pipeTestTimeout):
		t.Fatal("handshake did not return")
		return handshakeResult{}
	}
}

func handshakePipe(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	a, b := net.Pipe()
	t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
	for _, c := range []net.Conn{a, b} {
		if err := c.SetDeadline(time.Now().Add(pipeTestTimeout)); err != nil {
			t.Fatal(err)
		}
	}
	return a, b
}

func writePipeBytes(t *testing.T, conn net.Conn, wire []byte) {
	t.Helper()
	if _, err := conn.Write(wire); err != nil {
		t.Fatalf("write peer frame: %v", err)
	}
}

func expectPipeEOF(t *testing.T, conn net.Conn) {
	t.Helper()
	if f, err := ReadFrame(conn); !errors.Is(err, io.EOF) {
		t.Fatalf("expected closed peer, got frame %+v, error %v", f, err)
	}
}

type relayDeadlinePipe struct {
	net.Conn
	deadlines []time.Time
	limit     time.Duration
}

func (c *relayDeadlinePipe) SetDeadline(d time.Time) error {
	c.deadlines = append(c.deadlines, d)
	if !d.IsZero() && c.limit > 0 {
		d = time.Now().Add(c.limit)
	}
	return c.Conn.SetDeadline(d)
}

func TestRelayHandshakeSuccess(t *testing.T) {
	for _, tc := range []struct {
		name string
		bare bool
	}{
		{name: "deadline-capable"},
		{name: "read-writer-only", bare: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, server := handshakePipe(t)
			clientDeadline := &relayDeadlinePipe{Conn: client}
			serverDeadline := &relayDeadlinePipe{Conn: server}
			var c, s io.ReadWriter = clientDeadline, serverDeadline
			if tc.bare {
				c = struct{ io.ReadWriter }{client}
				s = struct{ io.ReadWriter }{server}
			}
			started := time.Now()
			result := startPipeHandshake(func() (string, error) {
				return ServerHandshake(s, "edge-α", "test-sëcret")
			})
			if peer, err := ClientHandshake(c, "viewer", "\x1c\t test-sëcret "); err != nil || peer != "edge-α" {
				t.Fatalf("client handshake: peer %q, error %v", peer, err)
			}
			if r := awaitPipeHandshake(t, result); r.err != nil || r.peer != "viewer" {
				t.Fatalf("server handshake: peer %q, error %v", r.peer, r.err)
			}
			if !tc.bare {
				for _, conn := range []*relayDeadlinePipe{clientDeadline, serverDeadline} {
					d := conn.deadlines
					if len(d) != 2 || d[0].Before(started.Add(handshakeTimeout)) || !d[1].IsZero() {
						t.Fatalf("handshake did not install and clear its deadline: %v", d)
					}
				}
			}

			// Both ends are still usable and the server sent no extra HELLO or ACK.
			ping := fromHex(t, "00000003090007")
			written := make(chan error, 1)
			go func() { _, err := server.Write(ping); written <- err }()
			if err := client.SetReadDeadline(time.Now().Add(pipeTestTimeout)); err != nil {
				t.Fatal(err)
			}
			if frame, err := ReadFrame(client); err != nil || frame.Type != TypePing || frame.Channel != 7 {
				t.Fatalf("first post-handshake frame: %+v, error %v", frame, err)
			}
			if err := <-written; err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRelayClientHandshakePythonWire(t *testing.T) {
	client, server := handshakePipe(t)
	result := startPipeHandshake(func() (string, error) {
		return ClientHandshake(client, "viewer", "test-sëcret")
	})
	// The Python fixture, with a nonzero channel to verify that readers ignore it.
	writePipeBytes(t, server, fromHex(t, "0000002e01002a000107656467652dceb120000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"))
	want := fromHex(t, "0000002d01000000010676696577657220f0e87216f450ebfe24e41e0ba18d8d898f9e63bde1ecf1ede6dd8abb6a577b34")
	got := make([]byte, len(want))
	if _, err := io.ReadFull(server, got); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("client response = %x, %v; want %x", got, err, want)
	}
	if r := awaitPipeHandshake(t, result); r.err != nil || r.peer != "edge-α" {
		t.Fatalf("client handshake without ACK: peer %q, error %v", r.peer, r.err)
	}
}

func TestRelayServerHandshakeFreshChallenge(t *testing.T) {
	const secret = "test-secret"
	var previousNonce, auth []byte
	for _, replay := range []bool{false, true} {
		client, server := handshakePipe(t)
		result := startPipeHandshake(func() (string, error) {
			return ServerHandshake(server, "edge", secret)
		})
		f, err := ReadFrame(client)
		if err != nil || f.Type != TypeHello || f.Channel != 0 {
			t.Fatalf("expected challenge HELLO on channel 0, got %+v, %v", f, err)
		}
		hello, err := DecodeHandshakeHello(f)
		if err != nil || hello.NodeID != "edge" || len(hello.Auth) != NonceLen || bytes.Equal(hello.Auth, previousNonce) {
			t.Fatalf("expected a fresh nonce in server HELLO, got %+v, %v", hello, err)
		}
		if !replay {
			previousNonce = hello.Auth
			auth, err = SignNonce(secret, hello.Auth)
			if err != nil {
				t.Fatal(err)
			}
		}
		payload, err := EncodeHello("viewer", auth)
		if err != nil {
			t.Fatal(err)
		}
		wire, err := EncodeFrame(TypeHello, 42, payload)
		if err != nil {
			t.Fatal(err)
		}
		writePipeBytes(t, client, wire)
		if replay {
			f, err := ReadFrame(client)
			if err != nil || f.Type != TypeError || f.Channel != 0 || string(f.Payload) != ErrorUnauthorized {
				t.Fatalf("expected unauthorized error frame for replay, got %+v, %v", f, err)
			}
			if r := awaitPipeHandshake(t, result); !errors.Is(r.err, ErrInvalidAuth) || r.peer != "" {
				t.Fatalf("server accepted replay: peer %q, error %v", r.peer, r.err)
			}
			expectPipeEOF(t, client)
		} else if r := awaitPipeHandshake(t, result); r.err != nil || r.peer != "viewer" {
			t.Fatalf("server handshake with nonzero response channel: peer %q, error %v", r.peer, r.err)
		}
	}
}

func TestRelayServerHandshakeWrongSecret(t *testing.T) {
	client, server := handshakePipe(t)
	result := startPipeHandshake(func() (string, error) {
		return ServerHandshake(server, "edge", "right-secret")
	})
	if _, err := ClientHandshake(client, "viewer", "wrong-secret"); err != nil {
		t.Fatalf("client should return after sending, without waiting for authentication: %v", err)
	}
	if err := client.SetReadDeadline(time.Now().Add(pipeTestTimeout)); err != nil {
		t.Fatal(err)
	}
	f, err := ReadFrame(client)
	if err != nil || f.Type != TypeError || f.Channel != 0 || string(f.Payload) != ErrorUnauthorized {
		t.Fatalf("expected unauthorized error frame, got %+v, %v", f, err)
	}
	if r := awaitPipeHandshake(t, result); !errors.Is(r.err, ErrInvalidAuth) || r.peer != "" {
		t.Fatalf("server handshake: peer %q, error %v", r.peer, r.err)
	}
	expectPipeEOF(t, client)
}

func TestRelayClientHandshakeInvalidChallenge(t *testing.T) {
	for _, tc := range []struct {
		name, wire string
		want       error
	}{
		{"wrong type", "00000003090000", ErrMalformedFrame},
		{"wrong version", "0000000701000000020000", ErrUnsupportedVersion},
		{"missing nonce", "0000000701000000010000", ErrInvalidAuth},
		{"malformed HELLO", "0000000701000000010020", ErrMalformedFrame},
		{"oversized frame", "00800001", ErrFrameTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, server := handshakePipe(t)
			result := startPipeHandshake(func() (string, error) {
				return ClientHandshake(client, "viewer", "secret")
			})
			writePipeBytes(t, server, fromHex(t, tc.wire))
			if r := awaitPipeHandshake(t, result); !errors.Is(r.err, tc.want) || r.peer != "" {
				t.Fatalf("client handshake: peer %q, error %v; want %v", r.peer, r.err, tc.want)
			}
			expectPipeEOF(t, server)
		})
	}
}

func TestRelayHandshakeBlankSecret(t *testing.T) {
	for name, handshake := range map[string]func(io.ReadWriter, string, string) (string, error){
		"client": ClientHandshake,
		"server": ServerHandshake,
	} {
		t.Run(name, func(t *testing.T) {
			for _, secret := range []string{"", " \t\x1f "} {
				local, peer := handshakePipe(t)
				result := startPipeHandshake(func() (string, error) { return handshake(local, "node", secret) })
				if r := awaitPipeHandshake(t, result); !errors.Is(r.err, ErrInvalidAuth) || r.peer != "" {
					t.Fatalf("blank secret: peer %q, error %v", r.peer, r.err)
				}
				expectPipeEOF(t, peer)
			}
		})
	}
}

func TestRelayHandshakeIOTimeout(t *testing.T) {
	for _, tc := range []struct {
		name      string
		handshake func(io.ReadWriter, string, string) (string, error)
	}{
		{"client read", ClientHandshake},
		{"server write", ServerHandshake},
	} {
		t.Run(tc.name, func(t *testing.T) {
			local, peer := handshakePipe(t)
			short := &relayDeadlinePipe{Conn: local, limit: 20 * time.Millisecond}
			if id, err := tc.handshake(short, "node", "secret"); !errors.Is(err, os.ErrDeadlineExceeded) || id != "" {
				t.Fatalf("stalled peer: node %q, error %v", id, err)
			}
			expectPipeEOF(t, peer)
		})
	}
}
