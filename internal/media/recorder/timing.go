package recorder

import (
	"bytes"
	"encoding/binary"
	"time"
)

// nextBox returns the first matching payload and the siblings following it.
// Only descend into known container boxes; never search inside sample bytes.
func nextBox(data []byte, want string) ([]byte, []byte) {
	r := bytes.NewReader(data)
	for off := int64(0); off < r.Size(); {
		kind, n, header, ok := boxAt(r, off, r.Size())
		if !ok {
			break
		}
		if kind == want {
			return data[off+header : off+n], data[off+n:]
		}
		off += n
	}
	return nil, nil
}

// In tkhd and mdhd the track ID and timescale respectively follow the
// full-box header and two creation/modification timestamps.
func headerField(b []byte) uint32 {
	if len(b) < 16 || b[0] > 1 {
		return 0
	}
	off := 12 + 8*int(b[0])
	if len(b) < off+4 {
		return 0
	}
	return binary.BigEndian.Uint32(b[off:])
}

type videoClock struct {
	track, scale uint32
	start, last  uint64
}

func readVideoClock(init []byte) (videoClock, error) {
	movie, _ := nextBox(init, "moov")
	for len(movie) > 0 {
		track, rest := nextBox(movie, "trak")
		movie = rest
		media, _ := nextBox(track, "mdia")
		handler, _ := nextBox(media, "hdlr")
		if len(handler) < 12 || string(handler[8:12]) != "vide" {
			continue
		}
		tkhd, _ := nextBox(track, "tkhd")
		mdhd, _ := nextBox(media, "mdhd")
		clock := videoClock{track: headerField(tkhd), scale: headerField(mdhd)}
		if clock.track == 0 || clock.scale == 0 {
			return videoClock{}, ErrInput
		}
		return clock, nil
	}
	return videoClock{}, ErrInput
}

func (c videoClock) decodeTime(fragment []byte) (uint64, error) {
	movie, _ := nextBox(fragment, "moof")
	for len(movie) > 0 {
		track, rest := nextBox(movie, "traf")
		movie = rest
		header, _ := nextBox(track, "tfhd")
		if len(header) < 8 || binary.BigEndian.Uint32(header[4:]) != c.track {
			continue
		}
		base, tail := nextBox(track, "tfdt")
		if len(base) < 4 || binary.BigEndian.Uint32(base)&0xffffff != 0 {
			return 0, ErrInput
		}
		if duplicate, _ := nextBox(tail, "tfdt"); duplicate != nil {
			return 0, ErrInput
		}
		switch {
		case len(base) == 8 && base[0] == 0:
			return uint64(binary.BigEndian.Uint32(base[4:])), nil
		case len(base) == 12 && base[0] == 1:
			return binary.BigEndian.Uint64(base[4:]), nil
		default:
			return 0, ErrInput
		}
	}
	return 0, ErrInput
}

// Compare whole seconds first: converting a 64-bit timestamp directly to
// nanoseconds can overflow. The remaining ticks fit in 32 bits.
func (c videoClock) reached(target time.Duration) bool {
	ticks, scale := c.last-c.start, uint64(c.scale)
	if seconds := ticks / scale; seconds != uint64(target/time.Second) {
		return seconds > uint64(target/time.Second)
	}
	return ticks%scale*uint64(time.Second) >= uint64(target%time.Second)*scale
}
