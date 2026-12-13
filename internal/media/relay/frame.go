// Package relay implements the pinned Python cluster media wire format and
// its client challenge-response primitives. It does not open connections.
// The v1 handshake authenticates possession of a shared secret to the verifier;
// it does not authenticate the challenge sender or protect the media stream.
package relay

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const (
	framePrefixSize = 4 // uint32 body length
	frameHeaderSize = 3 // uint8 type, uint16 channel

	MaxFrameBody       = 8 * 1024 * 1024
	MaxFramePayload    = MaxFrameBody - frameHeaderSize
	ChannelBufferBytes = 8 * 1024 * 1024 // Python's per-channel buffer budget, not enforced by the codec
)

const (
	TypeHello uint8 = 1 + iota
	TypeSubscribe
	TypeUnsubscribe
	TypeInit
	TypeFragment
	TypeReset
	TypeState
	TypeError
	TypePing
	TypePong
)

const (
	ErrorNotOwner     = "not_owner"
	ErrorUnknownCam   = "unknown_cam"
	ErrorUnauthorized = "unauthorized"

	StateOnline   = "online"
	StateOffline  = "offline"
	StateStarting = "starting"
)

var (
	ErrMalformedFrame = errors.New("malformed relay frame")
	ErrFrameTooLarge  = errors.New("relay frame body too large")
)

// Frame is one wire message. Channel is a stream ID, not a camera ID.
// Unknown types are preserved, as in the Python framing layer.
type Frame struct {
	Type    uint8
	Channel uint16
	Payload []byte
}

// EncodeFrame returns a full length-prefixed frame.
func EncodeFrame(msgType uint8, channel uint16, payload []byte) ([]byte, error) {
	if len(payload) > MaxFramePayload {
		return nil, fmt.Errorf("%w: payload length %d exceeds %d", ErrFrameTooLarge, len(payload), MaxFramePayload)
	}
	out := make([]byte, framePrefixSize+frameHeaderSize+len(payload))
	binary.BigEndian.PutUint32(out, uint32(len(out)-framePrefixSize))
	out[4] = msgType
	binary.BigEndian.PutUint16(out[5:7], channel)
	copy(out[7:], payload)
	return out, nil
}

// DecodeFrame decodes exactly one frame, rejecting trailing bytes. The returned
// payload aliases data.
func DecodeFrame(data []byte) (Frame, error) {
	if len(data) < framePrefixSize {
		return Frame{}, truncatedFrame("length prefix")
	}
	size, err := frameBodySize(data[:framePrefixSize])
	if err != nil {
		return Frame{}, err
	}
	body := data[framePrefixSize:]
	if len(body) < size {
		return Frame{}, truncatedFrame("body")
	}
	if len(body) > size {
		return Frame{}, fmt.Errorf("%w: trailing data", ErrMalformedFrame)
	}
	return decodeBody(body), nil
}

// ReadFrame reads one frame. It never reads the body of a frame with an
// invalid declared size. A clean end of stream returns io.EOF; a partial frame
// matches both ErrMalformedFrame and io.ErrUnexpectedEOF.
func ReadFrame(r io.Reader) (Frame, error) {
	var prefix [framePrefixSize]byte
	if _, err := io.ReadFull(r, prefix[:]); err != nil {
		if err == io.ErrUnexpectedEOF {
			return Frame{}, truncatedFrame("length prefix")
		}
		return Frame{}, err
	}
	size, err := frameBodySize(prefix[:])
	if err != nil {
		return Frame{}, err
	}
	body := make([]byte, size)
	if _, err := io.ReadFull(r, body); err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return Frame{}, truncatedFrame("body")
		}
		return Frame{}, err
	}
	return decodeBody(body), nil
}

func frameBodySize(prefix []byte) (int, error) {
	size := binary.BigEndian.Uint32(prefix)
	switch {
	case size < frameHeaderSize:
		return 0, fmt.Errorf("%w: body length %d below %d", ErrMalformedFrame, size, frameHeaderSize)
	case size > MaxFrameBody:
		return 0, fmt.Errorf("%w: body length %d exceeds %d", ErrFrameTooLarge, size, MaxFrameBody)
	default:
		return int(size), nil
	}
}

func decodeBody(body []byte) Frame {
	return Frame{Type: body[0], Channel: binary.BigEndian.Uint16(body[1:3]), Payload: body[3:]}
}

func truncatedFrame(part string) error {
	return fmt.Errorf("%w: truncated %s: %w", ErrMalformedFrame, part, io.ErrUnexpectedEOF)
}

// EncodeSubscribe returns the four-byte SUBSCRIBE payload, not a frame.
func EncodeSubscribe(cameraID uint32) []byte {
	return binary.BigEndian.AppendUint32(nil, cameraID)
}

func DecodeSubscribe(payload []byte) (uint32, error) {
	if len(payload) != 4 {
		return 0, fmt.Errorf("%w: SUBSCRIBE payload must be a uint32 camera ID", ErrMalformedFrame)
	}
	return binary.BigEndian.Uint32(payload), nil
}
