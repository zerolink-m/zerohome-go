package fmp4

import "encoding/binary"

const sampleIsNonSync = uint32(0x00010000)

// StartsWithNonSync reports whether the first sample in any moof track is
// marked non-sync. If flags cannot be determined, it returns false, matching
// the existing hub's convention for unparseable fragments.
func StartsWithNonSync(fragment []byte) bool {
	moof, ok := readBox(fragment)
	if !ok || moof.kind != "moof" {
		return false
	}
	for data := fragment[moof.header:moof.size]; len(data) > 0; {
		track, ok := readBox(data)
		if !ok {
			break
		}
		if track.kind == "traf" && firstTrackSampleNonSync(data[track.header:track.size]) {
			return true
		}
		data = data[track.size:]
	}
	return false
}

func firstTrackSampleNonSync(data []byte) bool {
	var defaultFlags uint32
	for len(data) > 0 {
		child, ok := readBox(data)
		if !ok {
			return false
		}
		payload := data[child.header:child.size]
		data = data[child.size:]
		if len(payload) < 8 {
			continue
		}
		flags := binary.BigEndian.Uint32(payload) & 0x00ffffff
		pos := 8
		switch child.kind {
		case "tfhd":
			if flags&0x01 != 0 {
				pos += 8
			}
			if flags&0x02 != 0 {
				pos += 4
			}
			if flags&0x08 != 0 {
				pos += 4
			}
			if flags&0x10 != 0 {
				pos += 4
			}
			if flags&0x20 != 0 && pos+4 <= len(payload) {
				defaultFlags = binary.BigEndian.Uint32(payload[pos:])
			}
		case "trun":
			if flags&0x01 != 0 {
				pos += 4
			}
			switch {
			case flags&0x04 != 0:
			case flags&0x400 != 0:
				if flags&0x100 != 0 {
					pos += 4
				}
				if flags&0x200 != 0 {
					pos += 4
				}
			default:
				return defaultFlags&sampleIsNonSync != 0
			}
			return pos+4 <= len(payload) && binary.BigEndian.Uint32(payload[pos:])&sampleIsNonSync != 0
		}
	}
	return false
}
