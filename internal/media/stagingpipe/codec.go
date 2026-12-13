// Package stagingpipe implements the one-way staging fixture media protocol.
// A valid stream says nothing about who launched the writer or its isolation.
package stagingpipe

import (
	"encoding/binary"
	"errors"
	"io"

	"github.com/zerolink-m/zerohome-go/internal/media/fmp4"
)

// Preamble is written once, immediately before the first record. Each record
// has a kind byte followed by a uint32 big-endian payload length.
const Preamble = "ZHMEDIA\x01"

const (
	MaxInitBytes     = fmp4.MaxInitBytes
	MaxFragmentBytes = fmp4.MaxFragmentBytes
	MaxPlaylistBytes = 16 << 10
	MaxAssets        = 3
	MaxNameBytes     = 128
	MaxTSBytes       = 2 << 20
	MaxSnapshotBytes = 4 + MaxPlaylistBytes + 1 + MaxAssets*(4+MaxNameBytes+4+MaxTSBytes)
)

var (
	ErrVersion  = errors.New("staging pipe: invalid version preamble")
	ErrFrame    = errors.New("staging pipe: invalid record kind, content, or order")
	ErrSize     = errors.New("staging pipe: invalid record or field length")
	ErrSnapshot = errors.New("staging pipe: invalid or non-advancing HLS snapshot")
)

type Kind uint8

const (
	Init Kind = 1 + iota
	Fragment
	HLS
)

// Record carries exactly one payload: MP4 for Init or Fragment, Snapshot for HLS.
type Record struct {
	Kind     Kind
	MP4      []byte
	Snapshot *Snapshot
}

// Snapshot contains exactly one complete TS asset for each playlist entry.
// Assets may be supplied in any order; names are matched exactly, never cleaned.
type Snapshot struct {
	Playlist string
	Assets   []Asset
}

type Asset struct {
	Name string
	TS   []byte
}

type streamState struct {
	init, haveFragment bool
	fragment           uint32
	hls                hlsState
}

func (s *streamState) checkKind(kind Kind) error {
	switch kind {
	case Init:
		if !s.init {
			return nil
		}
	case Fragment, HLS:
		if s.init {
			return nil
		}
	}
	return ErrFrame
}

func (s *streamState) accept(r Record) error {
	switch r.Kind {
	case Init:
		if !validInit(r.MP4) {
			return ErrFrame
		}
		s.init = true
	case Fragment:
		seq, ok := fragmentSequence(r.MP4)
		if !ok || (s.haveFragment && seq <= s.fragment) {
			return ErrFrame
		}
		s.fragment, s.haveFragment = seq, true
	case HLS:
		return s.hls.accept(r.Snapshot)
	}
	return nil
}

func maxPayload(kind Kind) int {
	switch kind {
	case Init:
		return MaxInitBytes
	case Fragment:
		return MaxFragmentBytes
	case HLS:
		return MaxSnapshotBytes
	default:
		return 0
	}
}

// Reader validates one stream, with no background buffering. Use one goroutine
// and do not reuse it after a failure. Use Receive for deadlines on a live pipe.
type Reader struct {
	r       io.Reader
	started bool
	err     error
	state   streamState
}

func NewReader(r io.Reader) *Reader { return &Reader{r: r} }

// Next returns an owned, validated record. EOF at a record boundary (including
// an empty input) is terminal; EOF mid-preamble, header or payload is truncation.
// Neither is a successful completion of a live stream.
func (r *Reader) Next() (Record, error) {
	if r.err != nil {
		return Record{}, r.err
	}
	out, err := r.next()
	if err != nil {
		r.err = err
		return Record{}, err
	}
	return out, nil
}

func (r *Reader) next() (Record, error) {
	if !r.started {
		var preamble [len(Preamble)]byte
		if _, err := io.ReadFull(r.r, preamble[:]); err != nil {
			return Record{}, err
		}
		if string(preamble[:]) != Preamble {
			return Record{}, ErrVersion
		}
		r.started = true
	}
	var header [5]byte
	if _, err := io.ReadFull(r.r, header[:]); err != nil {
		return Record{}, err
	}
	kind := Kind(header[0])
	if err := r.state.checkKind(kind); err != nil {
		return Record{}, err
	}
	n := binary.BigEndian.Uint32(header[1:])
	if n == 0 || n > uint32(maxPayload(kind)) {
		return Record{}, ErrSize
	}
	out := Record{Kind: kind}
	if kind == HLS {
		snap, err := decodeSnapshot(&io.LimitedReader{R: r.r, N: int64(n)})
		if err != nil {
			return Record{}, err
		}
		out.Snapshot = snap
	} else {
		out.MP4 = make([]byte, int(n))
		if err := readPayload(r.r, out.MP4); err != nil {
			return Record{}, err
		}
	}
	if err := r.state.accept(out); err != nil {
		return Record{}, err
	}
	return out, nil
}

func readPayload(r io.Reader, dst []byte) error {
	_, err := io.ReadFull(r, dst)
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

// Writer emits at most one record at a time and buffers no queue. Validation
// and I/O errors are terminal. Use one goroutine and do not mutate a record
// until Write returns. The underlying writer remains owned by the caller.
type Writer struct {
	w       io.Writer
	started bool
	err     error
	state   streamState
}

func NewWriter(w io.Writer) *Writer { return &Writer{w: w} }

func (w *Writer) Write(r Record) error {
	if w.err == nil {
		w.err = w.writeRecord(r)
	}
	return w.err
}

func (w *Writer) writeRecord(r Record) error {
	if err := w.state.checkKind(r.Kind); err != nil {
		return err
	}
	payload := r.MP4
	var size int
	if r.Kind == HLS {
		if r.Snapshot == nil || len(r.MP4) != 0 {
			return ErrFrame
		}
		var err error
		size, err = snapshotSize(r.Snapshot)
		if err != nil {
			return err
		}
	} else if r.Snapshot != nil {
		return ErrFrame
	} else if len(payload) == 0 || len(payload) > maxPayload(r.Kind) {
		return ErrSize
	}
	if err := w.state.accept(r); err != nil {
		return err
	}
	if r.Kind == HLS {
		payload = encodeSnapshot(r.Snapshot, size)
	}
	var header [5]byte
	header[0] = byte(r.Kind)
	binary.BigEndian.PutUint32(header[1:], uint32(len(payload)))
	if !w.started {
		if err := writeExact(w.w, []byte(Preamble)); err != nil {
			return err
		}
		w.started = true
	}
	if err := writeExact(w.w, header[:]); err != nil {
		return err
	}
	return writeExact(w.w, payload)
}

func writeExact(w io.Writer, b []byte) error {
	n, err := w.Write(b)
	if err == nil && n != len(b) {
		return io.ErrShortWrite
	}
	return err
}
