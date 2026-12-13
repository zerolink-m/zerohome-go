package stagingpipe

import (
	"encoding/binary"
	"math/bits"
)

// The ingest Splitter finds boundaries in FFmpeg stdout and will also emit
// standalone boxes (e.g. mfra on shutdown). The pipe admits only the fixture's
// exact top-level init and media shapes, not arbitrary Splitter outputs.
func takeBox(data []byte) (kind string, body, rest []byte, ok bool) {
	if len(data) < 8 {
		return "", nil, nil, false
	}
	size, header := uint64(binary.BigEndian.Uint32(data)), uint64(8)
	if size == 1 {
		if len(data) < 16 {
			return "", nil, nil, false
		}
		size, header = binary.BigEndian.Uint64(data[8:]), 16
	}
	if size < header || size > uint64(len(data)) {
		return "", nil, nil, false
	}
	return string(data[4:8]), data[header:size], data[size:], true
}

func validInit(data []byte) bool {
	kind, ftyp, rest, ok := takeBox(data)
	if !ok || kind != "ftyp" || len(ftyp) < 8 || len(ftyp)%4 != 0 {
		return false
	}
	kind, moov, rest, ok := takeBox(rest)
	return ok && kind == "moov" && len(rest) == 0 && validMovie(moov)
}

func validMovie(data []byte) bool {
	kind, body, data, ok := takeBox(data)
	if !ok || kind != "mvhd" || len(body) < 4 {
		return false
	}
	var track, extends bool
	for len(data) != 0 {
		kind, body, data, ok = takeBox(data)
		if !ok || len(body) == 0 {
			return false
		}
		switch kind {
		case "trak":
			if extends || !validMovieTrack(body) {
				return false
			}
			track = true
		case "mvex":
			if !track || extends || !validTrackDefaults(body) {
				return false
			}
			extends = true
		case "udta":
			if !extends || !validChildren(body) {
				return false
			}
		default:
			return false
		}
	}
	return extends
}

func validMovieTrack(data []byte) bool {
	kind, tkhd, rest, ok := takeBox(data)
	if !ok || kind != "tkhd" || len(tkhd) < 4 {
		return false
	}
	kind, mdia, rest, ok := takeBox(rest)
	return ok && kind == "mdia" && len(rest) == 0 && validChildren(mdia, "mdhd", "hdlr", "minf")
}

func validTrackDefaults(data []byte) bool {
	for len(data) != 0 {
		kind, trex, rest, ok := takeBox(data)
		if !ok || kind != "trex" || len(trex) != 24 {
			return false
		}
		data = rest
	}
	return true
}

// Check complete immediate boxes and required children in order; media payloads
// are not decoded by the codec.
func validChildren(data []byte, required ...string) bool {
	for len(data) != 0 {
		kind, body, rest, ok := takeBox(data)
		if !ok || len(body) == 0 {
			return false
		}
		if len(required) > 0 && kind == required[0] {
			required = required[1:]
		}
		data = rest
	}
	return len(required) == 0
}

func fragmentSequence(data []byte) (uint32, bool) {
	kind, moof, rest, ok := takeBox(data)
	if !ok || kind != "moof" {
		return 0, false
	}
	kind, mdat, rest, ok := takeBox(rest)
	if !ok || kind != "mdat" || len(mdat) == 0 || len(rest) != 0 {
		return 0, false
	}
	kind, mfhd, moof, ok := takeBox(moof)
	if !ok || kind != "mfhd" || len(mfhd) != 8 || binary.BigEndian.Uint32(mfhd) != 0 || len(moof) == 0 {
		return 0, false
	}
	seq := binary.BigEndian.Uint32(mfhd[4:])
	for len(moof) != 0 {
		kind, traf, rest, ok := takeBox(moof)
		if !ok || kind != "traf" || !validTrackFragment(traf) {
			return 0, false
		}
		moof = rest
	}
	return seq, true
}

func validTrackFragment(data []byte) bool {
	kind, tfhd, data, ok := takeBox(data)
	if !ok || kind != "tfhd" || !validTrackHeader(tfhd) {
		return false
	}
	kind, tfdt, data, ok := takeBox(data)
	if !ok || kind != "tfdt" || !(len(tfdt) == 8 && binary.BigEndian.Uint32(tfdt) == 0 ||
		len(tfdt) == 12 && binary.BigEndian.Uint32(tfdt) == 1<<24) || len(data) == 0 {
		return false
	}
	for len(data) != 0 {
		kind, trun, rest, ok := takeBox(data)
		if !ok || kind != "trun" || !validSampleRun(trun) {
			return false
		}
		data = rest
	}
	return true
}

func validTrackHeader(tfhd []byte) bool {
	if len(tfhd) < 8 || binary.BigEndian.Uint32(tfhd[4:]) == 0 {
		return false
	}
	// The fixture is muxed with default_base_moof: no absolute base offsets.
	const baseIsMoof = 0x020000
	const optional = 0x3a // sample description, duration, size, flags
	flags := binary.BigEndian.Uint32(tfhd)
	return flags & ^uint32(optional) == baseIsMoof && len(tfhd) == 8+4*bits.OnesCount32(flags&optional)
}

func validSampleRun(trun []byte) bool {
	if len(trun) < 8 || trun[0] > 1 {
		return false
	}
	const perRun = 0x005    // data offset, first sample's flags
	const perSample = 0xf00 // duration, size, flags, composition offset
	flags := binary.BigEndian.Uint32(trun) & 0xffffff
	count := uint64(binary.BigEndian.Uint32(trun[4:]))
	if count == 0 || flags & ^uint32(perRun|perSample) != 0 || flags&0x404 == 0x404 {
		return false
	}
	return uint64(len(trun)) == 8+4*(uint64(bits.OnesCount32(flags&perRun))+count*uint64(bits.OnesCount32(flags&perSample)))
}
