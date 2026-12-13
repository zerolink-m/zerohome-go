// Package fmp4 frames the fragmented MP4 stream produced by FFmpeg. It does
// not decode media; callers must feed data from just one stream per Splitter.
package fmp4

import (
	"bytes"
	"encoding/binary"
	"errors"
)

const (
	MaxInitBytes     = 1 << 20
	MaxFragmentBytes = 8<<20 - 3 // leave space for the cluster frame header
	MuxFragmentBytes = 4 << 20
)

var ErrFragmentTooLarge = errors.New("fMP4 fragment or initialization exceeds buffer limit")

type box struct {
	kind         string
	size, header int
}

// readBox returns only complete boxes. A zero size extends to EOF, which
// cannot be resolved on a live pipe; treat it as incomplete.
func readBox(data []byte) (box, bool) {
	if len(data) < 8 {
		return box{}, false
	}
	size := uint64(binary.BigEndian.Uint32(data))
	header := 8
	if size == 1 {
		header = 16
		if len(data) < header {
			return box{}, false
		}
		size = binary.BigEndian.Uint64(data[8:16])
	}
	if size < uint64(header) || size > uint64(len(data)) {
		return box{}, false
	}
	return box{kind: string(data[4:8]), size: int(size), header: header}, true
}

// Splitter is ready to use at its zero value. Reset it (or construct another)
// on source restart. It must not be used concurrently.
type Splitter struct {
	pending  []byte
	init     []byte
	initDone bool
	initScan int
	failed   bool
}

// Init returns a copy of the initialization segment once the first complete
// moof has established its boundary; it is called after Feed.
func (s *Splitter) Init() ([]byte, bool) {
	if !s.initDone || s.failed {
		return nil, false
	}
	return bytes.Clone(s.init), true
}

// Feed returns owned, complete media segments, normally moof+mdat. Standalone
// boxes preceding a later moof are delivered without changing their order.
// A fatal framing error returns no fragments for the current feed and leaves
// the splitter failed until the caller starts a new stream.
func (s *Splitter) Feed(chunk []byte) ([][]byte, error) {
	if s.failed {
		return nil, ErrFragmentTooLarge
	}
	var out [][]byte
	for len(chunk) > 0 {
		n := min(len(chunk), 64<<10)
		s.pending = append(s.pending, chunk[:n]...)
		chunk = chunk[n:]
		if !s.initDone && !s.findInit() {
			// A single Feed may include the whole first moof, so do not
			// apply the incomplete-init bound to our internal chunks.
			if s.initScan > MaxInitBytes || len(s.pending) > MaxInitBytes+MaxFragmentBytes ||
				len(chunk) == 0 && len(s.pending) > MaxInitBytes {
				return s.fail()
			}
			continue
		}
		var err error
		out, err = s.drain(out)
		if err != nil {
			return s.fail()
		}
	}
	return out, nil
}

func (s *Splitter) fail() ([][]byte, error) {
	s.pending, s.init, s.failed = nil, nil, true
	return nil, ErrFragmentTooLarge
}

func (s *Splitter) findInit() bool {
	for s.initScan <= MaxInitBytes {
		b, ok := readBox(s.pending[s.initScan:])
		if !ok {
			return false
		}
		if b.kind == "moof" {
			s.init = bytes.Clone(s.pending[:s.initScan])
			s.pending = s.pending[s.initScan:]
			s.initDone = true
			return true
		}
		s.initScan += b.size
	}
	return false
}

func (s *Splitter) drain(out [][]byte) ([][]byte, error) {
	for len(s.pending) > 0 {
		b, ok := readBox(s.pending)
		if !ok {
			break
		}
		n := b.size
		if b.kind == "moof" {
			following, ok := readBox(s.pending[n:])
			if !ok {
				break
			}
			if following.kind == "mdat" {
				n += following.size
			}
		}
		if n > MaxFragmentBytes {
			return nil, ErrFragmentTooLarge
		}
		out = append(out, bytes.Clone(s.pending[:n]))
		s.pending = s.pending[n:]
	}
	if len(s.pending) > MaxFragmentBytes {
		return nil, ErrFragmentTooLarge
	}
	if len(s.pending) == 0 {
		s.pending = nil
	}
	return out, nil
}
