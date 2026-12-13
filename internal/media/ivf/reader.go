// Package ivf reads VP8 frames from the IVF stream produced by FFmpeg. It
// checks container framing, not the contents of the VP8 bitstream.
package ivf

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/bits"
)

const (
	fileHeaderSize  = 32
	frameHeaderSize = 12
	clockRate90k    = 90_000

	// MaxFrameBytes matches the VP8 frame limit of the WebRTC sender.
	MaxFrameBytes = 4 << 20
)

var (
	ErrInvalidHeader  = errors.New("invalid IVF header")
	ErrInvalidSize    = errors.New("invalid IVF frame size")
	ErrTimingOverflow = errors.New("IVF timestamp or duration overflows 90 kHz ticks")
)

// Header describes a version 0 VP8 stream. An IVF timestamp unit is
// TimebaseNumerator / TimebaseDenominator seconds.
type Header struct {
	Width, Height       uint16
	TimebaseNumerator   uint32
	TimebaseDenominator uint32
	// FrameCount is advisory: FFmpeg cannot update it when writing to a pipe.
	FrameCount uint32
}

// Ticks90k converts a timestamp or duration in IVF units to 90 kHz ticks,
// rounding down. For fractional frame rates, subtract converted timestamps
// to get successive durations without rounding drift.
func (h Header) Ticks90k(units uint64) (uint64, error) {
	if h.TimebaseNumerator == 0 || h.TimebaseDenominator == 0 {
		return 0, fmt.Errorf("%w: zero timebase", ErrInvalidHeader)
	}
	hi, lo := bits.Mul64(units, uint64(h.TimebaseNumerator)*clockRate90k)
	den := uint64(h.TimebaseDenominator)
	if hi >= den {
		return 0, ErrTimingOverflow
	}
	ticks, _ := bits.Div64(hi, lo, den)
	return ticks, nil
}

// Frame holds one complete, opaque VP8 payload and its raw IVF timestamp.
type Frame struct {
	Data      []byte
	Timestamp uint64
}

// Reader reads frames in order from a single stream. Construct it with
// NewReader. It must not be used concurrently.
type Reader struct {
	src    io.Reader
	header Header
	err    error
}

// NewReader reads and validates the fixed 32-byte DKIF/VP80 header.
func NewReader(src io.Reader) (*Reader, error) {
	var b [fileHeaderSize]byte
	if _, err := io.ReadFull(src, b[:]); err != nil {
		return nil, fmt.Errorf("read IVF file header: %w", requiredBytesError(err))
	}
	if string(b[:4]) != "DKIF" || binary.LittleEndian.Uint16(b[4:6]) != 0 ||
		binary.LittleEndian.Uint16(b[6:8]) != fileHeaderSize || string(b[8:12]) != "VP80" {
		return nil, fmt.Errorf("%w: expected a 32-byte DKIF version 0 VP80 header", ErrInvalidHeader)
	}
	h := Header{
		Width:               binary.LittleEndian.Uint16(b[12:14]),
		Height:              binary.LittleEndian.Uint16(b[14:16]),
		TimebaseDenominator: binary.LittleEndian.Uint32(b[16:20]),
		TimebaseNumerator:   binary.LittleEndian.Uint32(b[20:24]),
		FrameCount:          binary.LittleEndian.Uint32(b[24:28]),
	}
	if h.Width == 0 || h.Height == 0 {
		return nil, fmt.Errorf("%w: zero dimensions", ErrInvalidHeader)
	}
	if h.TimebaseNumerator == 0 || h.TimebaseDenominator == 0 {
		return nil, fmt.Errorf("%w: zero timebase", ErrInvalidHeader)
	}
	return &Reader{src: src, header: h}, nil
}

// Header returns a copy of the parsed file header.
func (r *Reader) Header() Header { return r.header }

// ReadFrame reads one frame with an independently owned payload. EOF before
// the next frame header is a clean end of stream, regardless of FrameCount;
// EOF within a header or payload is io.ErrUnexpectedEOF (wrapped). A read or
// framing error is terminal and is returned by subsequent calls.
func (r *Reader) ReadFrame() (Frame, error) {
	if r.err != nil {
		return Frame{}, r.err
	}
	f, err := r.readFrame()
	r.err = err
	return f, err
}

func (r *Reader) readFrame() (Frame, error) {
	var b [frameHeaderSize]byte
	if _, err := io.ReadFull(r.src, b[:]); err != nil {
		if err == io.EOF {
			return Frame{}, io.EOF
		}
		return Frame{}, fmt.Errorf("read IVF frame header: %w", err)
	}
	size := binary.LittleEndian.Uint32(b[:4])
	if size == 0 || size > MaxFrameBytes {
		return Frame{}, fmt.Errorf("%w: %d bytes (want 1–%d)", ErrInvalidSize, size, MaxFrameBytes)
	}
	data := make([]byte, int(size))
	if _, err := io.ReadFull(r.src, data); err != nil {
		return Frame{}, fmt.Errorf("read IVF frame payload: %w", requiredBytesError(err))
	}
	return Frame{Data: data, Timestamp: binary.LittleEndian.Uint64(b[4:])}, nil
}

func requiredBytesError(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}
