package relay

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

const (
	ProtocolVersion   = 1
	NonceLen          = 32
	MaxHelloNodeBytes = 64 // encoder limit; the Python decoder accepts the full uint8 length
)

var (
	ErrUnsupportedVersion = errors.New("unsupported relay protocol version")
	ErrInvalidAuth        = errors.New("invalid relay handshake authentication input")
)

// Hello is the parsed HELLO payload. Auth is a nonce in the challenge and a
// MAC in the response. Decoding a HELLO does not authenticate it.
type Hello struct {
	Version uint16
	NodeID  string
	Auth    []byte
}

// EncodeHello encodes a v1 HELLO payload, not a frame. Like Python, it truncates
// node ID bytes at 64 even when this cuts a UTF-8 character in the middle.
// Empty auth is representable on the wire but is not accepted by AuthOK.
func EncodeHello(nodeID string, auth []byte) ([]byte, error) {
	if len(auth) != 0 && len(auth) != NonceLen {
		return nil, fmt.Errorf("%w: HELLO auth must be empty or %d bytes", ErrMalformedFrame, NonceLen)
	}
	if !utf8.ValidString(nodeID) {
		return nil, fmt.Errorf("%w: HELLO node ID is not UTF-8", ErrMalformedFrame)
	}
	nodeID = nodeID[:min(len(nodeID), MaxHelloNodeBytes)]
	payload := make([]byte, 4+len(nodeID)+len(auth))
	binary.BigEndian.PutUint16(payload, ProtocolVersion)
	payload[2] = byte(len(nodeID))
	copy(payload[3:], nodeID)
	payload[3+len(nodeID)] = byte(len(auth))
	copy(payload[4+len(nodeID):], auth)
	return payload, nil
}

// DecodeHello parses a HELLO payload without checking the protocol version.
// The returned Auth aliases payload.
func DecodeHello(payload []byte) (Hello, error) {
	if len(payload) < 4 {
		return Hello{}, fmt.Errorf("%w: short HELLO payload", ErrMalformedFrame)
	}
	nodeLen := int(payload[2])
	if len(payload) < 4+nodeLen {
		return Hello{}, fmt.Errorf("%w: truncated HELLO node ID or missing auth length", ErrMalformedFrame)
	}
	authLen := int(payload[3+nodeLen])
	if (authLen != 0 && authLen != NonceLen) || len(payload) != 4+nodeLen+authLen {
		return Hello{}, fmt.Errorf("%w: bad HELLO auth length", ErrMalformedFrame)
	}
	return Hello{
		Version: binary.BigEndian.Uint16(payload[:2]),
		NodeID:  pythonUTF8Replace(payload[3 : 3+nodeLen]),
		Auth:    payload[4+nodeLen:],
	}, nil
}

// DecodeHandshakeHello checks the frame type and version, but not the auth
// value. As in Python, senders use channel 0 and receivers ignore the channel.
func DecodeHandshakeHello(frame Frame) (Hello, error) {
	if frame.Type != TypeHello {
		return Hello{}, fmt.Errorf("%w: expected HELLO, got type %d", ErrMalformedFrame, frame.Type)
	}
	hello, err := DecodeHello(frame.Payload)
	if err != nil {
		return Hello{}, err
	}
	if hello.Version != ProtocolVersion {
		return Hello{}, fmt.Errorf("%w: %d", ErrUnsupportedVersion, hello.Version)
	}
	return hello, nil
}

// NewNonce returns a cryptographically random challenge. Use a fresh nonce
// for each handshake and only accept a response to that handshake's nonce.
func NewNonce() []byte {
	nonce := make([]byte, NonceLen)
	rand.Read(nonce)
	return nonce
}

// SignNonce returns HMAC-SHA256(secret, nonce). It requires a nonempty secret
// and a 32-byte nonce. The secret is used verbatim; normalize configuration
// before calling if matching Python's whitespace-trimming configuration layer.
func SignNonce(secret string, nonce []byte) ([]byte, error) {
	if secret == "" || len(nonce) != NonceLen {
		return nil, fmt.Errorf("%w: need a nonempty secret and a %d-byte nonce", ErrInvalidAuth, NonceLen)
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(nonce)
	return mac.Sum(nil), nil
}

// AuthOK verifies the response MAC in constant time for valid-length values.
// It never authorizes empty-secret mode; no peer or transport policy is applied
// by this package.
func AuthOK(secret string, nonce, auth []byte) bool {
	if len(auth) != sha256.Size {
		return false
	}
	expected, err := SignNonce(secret, nonce)
	return err == nil && hmac.Equal(auth, expected)
}

// Python replaces a valid but incomplete multibyte prefix with one U+FFFD,
// including when the next byte is an invalid continuation. Invalid starter
// bytes, by contrast, are each replaced separately.
func pythonUTF8Replace(raw []byte) string {
	if utf8.Valid(raw) {
		return string(raw)
	}
	var out strings.Builder
	for len(raw) != 0 {
		r, n := utf8.DecodeRune(raw)
		if r == utf8.RuneError && n == 1 {
			for n < len(raw) && !utf8.FullRune(raw[:n+1]) {
				n++
			}
		}
		out.WriteRune(r)
		raw = raw[n:]
	}
	return out.String()
}
