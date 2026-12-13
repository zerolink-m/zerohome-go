package recorder

import (
	"bytes"
	"encoding/binary"
	"io"

	"github.com/zerolink-m/zerohome-go/internal/media/fmp4"
)

// boxAt checks top-level framing only. FFmpeg handles the contents of boxes.
// Refuse sizes that extend implicitly to EOF; the ingest muxer emits explicit
// sizes even for the final fragment.
func boxAt(r io.ReaderAt, off, end int64) (kind string, size, header int64, ok bool) {
	var b [16]byte
	if end-off < 8 {
		return "", 0, 0, false
	}
	if _, err := r.ReadAt(b[:8], off); err != nil {
		return "", 0, 0, false
	}
	n := uint64(binary.BigEndian.Uint32(b[:4]))
	header = 8
	if n == 1 {
		header = 16
		if end-off < header {
			return "", 0, 0, false
		}
		if _, err := r.ReadAt(b[8:], off+8); err != nil {
			return "", 0, 0, false
		}
		n = binary.BigEndian.Uint64(b[8:])
	}
	if n < uint64(header) || n > uint64(end-off) {
		return "", 0, 0, false
	}
	return string(b[4:8]), int64(n), header, true
}

func validSource(src []byte) bool {
	if len(src) == 0 || len(src) > MaxInputBytes {
		return false
	}
	r := bytes.NewReader(src)
	off := pairSize(r, "ftyp", "moov", fmp4.MaxInitBytes)
	if off == 0 {
		return false
	}
	pairs := 0
	for off < len(src) {
		r.Reset(src[off:])
		n := pairSize(r, "moof", "mdat", fmp4.MaxFragmentBytes)
		if n == 0 {
			return pairs > 0 && isTrailer(src[off:])
		}
		if pairs == 0 && fmp4.StartsWithNonSync(src[off:off+n]) {
			return false
		}
		off += n
		pairs++
	}
	return pairs > 0
}

// pairSize returns zero unless both boxes are nonempty and fit the limit.
func pairSize(r *bytes.Reader, first, second string, limit int) int {
	end := r.Size()
	var off int64
	for _, want := range []string{first, second} {
		kind, n, header, ok := boxAt(r, off, end)
		if !ok || kind != want || n == header || off+n > int64(limit) {
			return 0
		}
		off += n
	}
	return int(off)
}

func isTrailer(src []byte) bool {
	kind, n, header, ok := boxAt(bytes.NewReader(src), 0, int64(len(src)))
	return ok && kind == "mfra" && n > header && n == int64(len(src)) && n <= fmp4.MaxFragmentBytes
}

func completeOutput(r io.ReaderAt, end int64) bool {
	if end <= 0 || end >= maxOutputBytes {
		return false
	}
	var data, movie bool
	for off := int64(0); off < end; {
		kind, n, header, ok := boxAt(r, off, end)
		if !ok || (off == 0 && kind != "ftyp") {
			return false
		}
		switch kind {
		case "ftyp":
			if off != 0 || n-header < 8 {
				return false
			}
		case "mdat":
			if data || n == header {
				return false
			}
			data = true
		case "moov":
			if movie || n == header {
				return false
			}
			movie = true
		case "free", "wide":
		default:
			return false
		}
		off += n
	}
	return data && movie
}
