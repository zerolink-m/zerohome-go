package relay

import (
	"fmt"
	"io"
	"strings"
	"time"
	"unicode"
)

const handshakeTimeout = 10 * time.Second

// ClientHandshake reads the server's HELLO challenge, sends a signed HELLO,
// and returns the server's claimed node ID. The v1 protocol has no success
// acknowledgment: a nil error means the response was sent, not accepted. The
// server's identity is not authenticated by this exchange.
//
// Like ServerHandshake, it trims the secret as Python does and rejects a
// blank secret before sending or reading any frames.
func ClientHandshake(rw io.ReadWriter, nodeID, secret string) (string, error) {
	return runHandshake(rw, secret, func(secret string) (string, error) {
		hello, err := readHandshakeHello(rw)
		if err != nil {
			return "", fmt.Errorf("read relay challenge: %w", err)
		}
		auth, err := SignNonce(secret, hello.Auth)
		if err != nil {
			return "", fmt.Errorf("sign relay challenge: %w", err)
		}
		if err := writeHandshakeHello(rw, nodeID, auth); err != nil {
			return "", fmt.Errorf("send relay response: %w", err)
		}
		return hello.NodeID, nil
	})
}

// ServerHandshake sends a fresh HELLO challenge, verifies the client's HELLO,
// and returns the client's claimed node ID. The MAC proves possession of the
// shared secret; it does not bind the node ID to an identity.
//
// Both helpers require exclusive use of the stream during the exchange. If it
// supports SetDeadline, they replace any existing deadline with a 10-second
// read/write deadline and clear it on success. Otherwise the caller must bound
// blocking I/O. Success leaves the stream open. Failure closes it if it is an
// io.Closer; otherwise the caller must discard it.
func ServerHandshake(rw io.ReadWriter, nodeID, secret string) (string, error) {
	return runHandshake(rw, secret, func(secret string) (string, error) {
		nonce := NewNonce()
		if err := writeHandshakeHello(rw, nodeID, nonce); err != nil {
			return "", fmt.Errorf("send relay challenge: %w", err)
		}
		hello, err := readHandshakeHello(rw)
		if err != nil {
			return "", fmt.Errorf("read relay response: %w", err)
		}
		if !AuthOK(secret, nonce, hello.Auth) {
			// As in Python, a well-formed HELLO with invalid auth gets a
			// best-effort rejection. Do not mask the auth failure with an I/O error.
			_ = writeHandshakeFrame(rw, TypeError, []byte(ErrorUnauthorized))
			return "", fmt.Errorf("%w: %s", ErrInvalidAuth, ErrorUnauthorized)
		}
		return hello.NodeID, nil
	})
}

func runHandshake(rw io.ReadWriter, secret string, exchange func(string) (string, error)) (peerID string, err error) {
	deadline, hasDeadline := rw.(interface{ SetDeadline(time.Time) error })
	closer, canClose := rw.(io.Closer)
	deadlineAttempted := false
	defer func() {
		if deadlineAttempted && (err == nil || !canClose) {
			if clearErr := deadline.SetDeadline(time.Time{}); clearErr != nil && err == nil {
				peerID, err = "", fmt.Errorf("clear relay handshake deadline: %w", clearErr)
			}
		}
		if err != nil && canClose {
			_ = closer.Close()
		}
	}()

	// Python str.strip also includes the four ASCII information separators.
	secret = strings.TrimFunc(secret, func(r rune) bool {
		return unicode.IsSpace(r) || (r >= 0x1c && r <= 0x1f)
	})
	if secret == "" {
		return "", fmt.Errorf("%w: blank relay secret", ErrInvalidAuth)
	}
	if hasDeadline {
		deadlineAttempted = true
		if err := deadline.SetDeadline(time.Now().Add(handshakeTimeout)); err != nil {
			return "", fmt.Errorf("set relay handshake deadline: %w", err)
		}
	}
	return exchange(secret)
}

func readHandshakeHello(r io.Reader) (Hello, error) {
	frame, err := ReadFrame(r)
	if err != nil {
		return Hello{}, err
	}
	return DecodeHandshakeHello(frame)
}

func writeHandshakeHello(w io.Writer, nodeID string, auth []byte) error {
	payload, err := EncodeHello(nodeID, auth)
	if err != nil {
		return err
	}
	return writeHandshakeFrame(w, TypeHello, payload)
}

func writeHandshakeFrame(w io.Writer, msgType uint8, payload []byte) error {
	frame, err := EncodeFrame(msgType, 0, payload)
	if err != nil {
		return err
	}
	n, err := w.Write(frame)
	if err == nil && n != len(frame) {
		return io.ErrShortWrite
	}
	return err
}
