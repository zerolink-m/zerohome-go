package relay

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
)

// Golden vectors were generated with Python media_protocol.py from
// 2d9667fa5862e34a8cf7240a017bc40a61cc5a61, not with the Go implementation.
func TestPythonFrameGolden(t *testing.T) {
	emptyHello, err := EncodeHello("", nil)
	if err != nil {
		t.Fatal(err)
	}
	var stream bytes.Buffer
	tests := []struct {
		name string
		want Frame
		hex  string
	}{
		{"empty HELLO", Frame{TypeHello, 0, emptyHello}, "0000000701000000010000"},
		{"SUBSCRIBE", Frame{TypeSubscribe, 0xabcd, EncodeSubscribe(0x89abcdef)}, "0000000702abcd89abcdef"},
		{"FRAGMENT", Frame{TypeFragment, 0xffff, []byte{0, 0xff, 0x80, 1}}, "0000000705ffff00ff8001"},
		{"PING", Frame{TypePing, 0, nil}, "00000003090000"},
		{"unknown type", Frame{0xff, 7, nil}, "00000003ff0007"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			golden := fromHex(t, tt.hex)
			stream.Write(golden)
			encoded, err := EncodeFrame(tt.want.Type, tt.want.Channel, tt.want.Payload)
			if err != nil || !bytes.Equal(encoded, golden) {
				t.Fatalf("EncodeFrame = %x, %v; want %x", encoded, err, golden)
			}
			got, err := DecodeFrame(golden)
			checkFrame(t, got, err, tt.want)
		})
	}
	reader := iotest.OneByteReader(&stream)
	for _, tt := range tests {
		got, err := ReadFrame(reader)
		checkFrame(t, got, err, tt.want)
	}
	if _, err := ReadFrame(reader); err != io.EOF {
		t.Fatalf("end of stream = %v; want EOF", err)
	}
}

func TestFrameRejections(t *testing.T) {
	for _, tt := range []struct {
		name, wire string
		want       error
		truncated  bool
		prefixOnly bool
	}{
		{"truncated prefix", "000000", ErrMalformedFrame, true, false},
		{"zero body", "00000000aabbcc", ErrMalformedFrame, false, true},
		{"short body length", "00000002aabbcc", ErrMalformedFrame, false, true},
		{"oversized length", "00800001aabbcc", ErrFrameTooLarge, false, true},
		{"max uint32 length", "ffffffffaabbcc", ErrFrameTooLarge, false, true},
		{"missing body", "00000003", ErrMalformedFrame, true, false},
		{"truncated body", "00000004050000", ErrMalformedFrame, true, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			wire := fromHex(t, tt.wire)
			r := bytes.NewReader(wire)
			_, readErr := ReadFrame(r)
			_, decodeErr := DecodeFrame(wire)
			for _, err := range []error{readErr, decodeErr} {
				if !errors.Is(err, tt.want) || errors.Is(err, io.ErrUnexpectedEOF) != tt.truncated {
					t.Fatalf("got %v; want %v (truncated=%v)", err, tt.want, tt.truncated)
				}
			}
			if tt.prefixOnly && r.Len() != len(wire)-4 {
				t.Fatal("read beyond prefix for invalid body length")
			}
		})
	}
	if _, err := DecodeFrame(fromHex(t, "00000003090000ff")); !errors.Is(err, ErrMalformedFrame) {
		t.Fatalf("trailing bytes: %v", err)
	}
}

func TestFrameSizeBoundary(t *testing.T) {
	payload := make([]byte, 8*1024*1024-2)
	payload[0], payload[len(payload)-2] = 0xff, 0xab
	encoded, err := EncodeFrame(TypeFragment, 1, payload[:len(payload)-1])
	if err != nil {
		t.Fatal(err)
	}
	if got := binary.BigEndian.Uint32(encoded); got != 8*1024*1024 {
		t.Fatalf("body length = %d", got)
	}
	got, err := ReadFrame(bytes.NewReader(encoded))
	checkFrame(t, got, err, Frame{TypeFragment, 1, payload[:len(payload)-1]})
	if _, err := EncodeFrame(TypeFragment, 1, payload); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("oversized encode: %v", err)
	}
}

func TestSubscribe(t *testing.T) {
	for _, id := range []uint32{0, 0x89abcdef, 0xffffffff} {
		got, err := DecodeSubscribe(EncodeSubscribe(id))
		if err != nil || got != id {
			t.Fatalf("camera ID = %08x, %v; want %08x", got, err, id)
		}
	}
	for _, length := range []int{0, 3, 5} {
		if _, err := DecodeSubscribe(make([]byte, length)); !errors.Is(err, ErrMalformedFrame) {
			t.Fatalf("SUBSCRIBE length %d: %v", length, err)
		}
	}
}

func TestPythonHandshakeGolden(t *testing.T) {
	const secret = "test-sëcret"
	nonce := fromHex(t, "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f")
	auth, err := SignNonce(secret, nonce)
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		nodeID string
		auth   []byte
		wire   string
	}{
		{"edge-α", nonce, "0000002e010000000107656467652dceb120000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"},
		{"viewer", auth, "0000002d01000000010676696577657220f0e87216f450ebfe24e41e0ba18d8d898f9e63bde1ecf1ede6dd8abb6a577b34"},
	} {
		golden := fromHex(t, tt.wire)
		payload, err := EncodeHello(tt.nodeID, tt.auth)
		if err != nil {
			t.Fatal(err)
		}
		encoded, err := EncodeFrame(TypeHello, 0, payload)
		if err != nil || !bytes.Equal(encoded, golden) {
			t.Fatalf("HELLO = %x, %v; want %x", encoded, err, golden)
		}
		f, err := DecodeFrame(golden)
		if err != nil {
			t.Fatal(err)
		}
		h, err := DecodeHandshakeHello(f)
		if err != nil || h.Version != 1 || h.NodeID != tt.nodeID || !bytes.Equal(h.Auth, tt.auth) {
			t.Fatalf("decoded HELLO = %+v, %v", h, err)
		}
		if tt.nodeID == "viewer" && !AuthOK(secret, nonce, h.Auth) {
			t.Fatal("did not verify Python response")
		}
	}
}

func TestHelloNodeCompatibility(t *testing.T) {
	prefix := strings.Repeat("a", 62)
	payload, err := EncodeHello(prefix+"€", nil)
	golden := fromHex(t, "000140"+strings.Repeat("61", 62)+"e28200")
	if err != nil || !bytes.Equal(payload, golden) {
		t.Fatalf("truncated UTF-8 HELLO = %x, %v; want %x", payload, err, golden)
	}
	h, err := DecodeHello(golden)
	if err != nil || h.NodeID != prefix+"�" || len(h.Auth) != 0 {
		t.Fatalf("decoded truncated node = %+v, %v", h, err)
	}
	h, err = DecodeHello(fromHex(t, "000105e28241ffff00"))
	if err != nil || h.NodeID != "�A��" {
		t.Fatalf("decoded malformed node = %+v, %v", h, err)
	}
	payload = append(append([]byte{0, 1, 255}, bytes.Repeat([]byte("x"), 255)...), 0)
	h, err = DecodeHandshakeHello(Frame{TypeHello, 9, payload})
	if err != nil || h.NodeID != strings.Repeat("x", 255) {
		t.Fatalf("decode of full uint8 node length = %+v, %v", h, err)
	}
}

func TestHelloRejections(t *testing.T) {
	for _, wire := range []string{"", "000100", "0001026100", "00010001aa", "00010020", "00010000ff"} {
		if _, err := DecodeHello(fromHex(t, wire)); !errors.Is(err, ErrMalformedFrame) {
			t.Errorf("DecodeHello(%q): %v", wire, err)
		}
	}
	if _, err := EncodeHello("node", []byte{1}); !errors.Is(err, ErrMalformedFrame) {
		t.Fatalf("invalid auth length: %v", err)
	}
	if _, err := EncodeHello("\xff", nil); !errors.Is(err, ErrMalformedFrame) {
		t.Fatalf("invalid UTF-8 input: %v", err)
	}
	payload := fromHex(t, "00020000")
	if h, err := DecodeHello(payload); err != nil || h.Version != 2 {
		t.Fatalf("raw decode should retain version: %+v, %v", h, err)
	}
	if _, err := DecodeHandshakeHello(Frame{TypeHello, 0, payload}); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("unsupported version: %v", err)
	}
	if _, err := DecodeHandshakeHello(Frame{TypePing, 0, payload}); !errors.Is(err, ErrMalformedFrame) {
		t.Fatalf("wrong handshake frame type: %v", err)
	}
}

func TestAuthRejections(t *testing.T) {
	nonce, otherNonce := NewNonce(), NewNonce()
	if len(nonce) != NonceLen || len(otherNonce) != NonceLen || bytes.Equal(nonce, otherNonce) {
		t.Fatal("expected two distinct 32-byte challenges")
	}
	tag, err := SignNonce("secret", nonce)
	if err != nil || !AuthOK("secret", nonce, tag) {
		t.Fatal("fresh challenge failed verification")
	}
	tampered := bytes.Clone(tag)
	tampered[0] ^= 1
	for _, tt := range []struct {
		name, secret string
		nonce, tag   []byte
	}{
		{"wrong secret", "wrong", nonce, tag},
		{"replay", "secret", otherNonce, tag},
		{"tampered MAC", "secret", nonce, tampered},
		{"missing MAC", "secret", nonce, nil},
		{"short MAC", "secret", nonce, tag[:31]},
		{"short nonce", "secret", nonce[:31], tag},
		{"empty nonce", "secret", nil, tag},
		{"empty secret", "", nonce, tag},
	} {
		if AuthOK(tt.secret, tt.nonce, tt.tag) {
			t.Errorf("accepted %s", tt.name)
		}
	}
	if _, err := SignNonce("secret", nil); !errors.Is(err, ErrInvalidAuth) {
		t.Fatalf("sign without nonce: %v", err)
	}
	if _, err := SignNonce("", nonce); !errors.Is(err, ErrInvalidAuth) {
		t.Fatalf("sign without secret: %v", err)
	}
}

func checkFrame(t *testing.T, got Frame, err error, want Frame) {
	t.Helper()
	if err != nil || got.Type != want.Type || got.Channel != want.Channel || !bytes.Equal(got.Payload, want.Payload) {
		t.Fatalf("got type %d channel %d payload len %d (err %v); want type %d channel %d payload len %d",
			got.Type, got.Channel, len(got.Payload), err, want.Type, want.Channel, len(want.Payload))
	}
}

func fromHex(t *testing.T, text string) []byte {
	t.Helper()
	data, err := hex.DecodeString(text)
	if err != nil {
		t.Fatal(err)
	}
	return data
}
