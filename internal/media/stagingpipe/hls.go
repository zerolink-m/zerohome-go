package stagingpipe

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// CollectSnapshot reads one advancing window from a live HLS process. An
// unchanged playlist or concurrent eviction yields no batch. The writer still
// validates TS framing, window continuity and immutability before publication.
func CollectSnapshot(text string, previous uint64, open func(string) (*os.File, error)) (*Snapshot, uint64, error) {
	if text == "" {
		return nil, previous, nil
	}
	if len(text) > MaxPlaylistBytes {
		return nil, previous, ErrSize
	}
	p, ok := parsePlaylist(text)
	if !ok || p.next < previous {
		return nil, previous, ErrSnapshot
	}
	if p.next == previous {
		return nil, previous, nil
	}
	snap := &Snapshot{Playlist: text}
	for _, name := range p.names[:p.next-p.first] {
		f, err := open(name)
		if errors.Is(err, os.ErrNotExist) {
			return nil, previous, nil
		}
		if err != nil {
			return nil, previous, ErrSnapshot
		}
		data, err := io.ReadAll(io.LimitReader(f, MaxTSBytes+1))
		closeErr := f.Close()
		if err != nil || closeErr != nil || len(data) == 0 || len(data) > MaxTSBytes {
			return nil, previous, ErrSnapshot
		}
		snap.Assets = append(snap.Assets, Asset{Name: name, TS: data})
	}
	return snap, p.next, nil
}

func snapshotSize(s *Snapshot) (int, error) {
	if len(s.Playlist) == 0 || len(s.Playlist) > MaxPlaylistBytes || len(s.Assets) == 0 || len(s.Assets) > MaxAssets {
		return 0, ErrSize
	}
	n := 4 + len(s.Playlist) + 1
	for _, a := range s.Assets {
		if len(a.Name) == 0 || len(a.Name) > MaxNameBytes || len(a.TS) == 0 || len(a.TS) > MaxTSBytes {
			return 0, ErrSize
		}
		n += 4 + len(a.Name) + 4 + len(a.TS)
	}
	return n, nil
}

func encodeSnapshot(s *Snapshot, size int) []byte {
	appendString := func(out []byte, text string) []byte {
		return append(binary.BigEndian.AppendUint32(out, uint32(len(text))), text...)
	}
	out := appendString(make([]byte, 0, size), s.Playlist)
	out = append(out, byte(len(s.Assets)))
	for _, a := range s.Assets {
		out = appendString(out, a.Name)
		out = append(binary.BigEndian.AppendUint32(out, uint32(len(a.TS))), a.TS...)
	}
	return out
}

func decodeSnapshot(in *io.LimitedReader) (*Snapshot, error) {
	field := func(max int) ([]byte, error) {
		var size [4]byte
		if err := readPayload(in, size[:]); err != nil {
			return nil, err
		}
		n := binary.BigEndian.Uint32(size[:])
		if n == 0 || n > uint32(max) || int64(n) > in.N {
			return nil, ErrSize
		}
		data := make([]byte, int(n))
		return data, readPayload(in, data)
	}
	playlist, err := field(MaxPlaylistBytes)
	if err != nil {
		return nil, err
	}
	var count [1]byte
	if err := readPayload(in, count[:]); err != nil {
		return nil, err
	}
	if count[0] == 0 || count[0] > MaxAssets {
		return nil, ErrSize
	}
	snap := &Snapshot{Playlist: string(playlist), Assets: make([]Asset, 0, count[0])}
	for range int(count[0]) {
		name, err := field(MaxNameBytes)
		if err != nil {
			return nil, err
		}
		ts, err := field(MaxTSBytes)
		if err != nil {
			return nil, err
		}
		snap.Assets = append(snap.Assets, Asset{Name: string(name), TS: ts})
	}
	if in.N != 0 {
		return nil, ErrSnapshot
	}
	return snap, nil
}

const (
	sequenceTag = "#EXT-X-MEDIA-SEQUENCE:"
	targetTag   = "#EXT-X-TARGETDURATION:"
	versionTag  = "#EXT-X-VERSION:"
	dateTag     = "#EXT-X-PROGRAM-DATE-TIME:"
	infTag      = "#EXTINF:"
)

var (
	durationPattern = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?$`)
	stampPattern    = regexp.MustCompile(`^[A-Z2-7]{26,}-(0|[1-9][0-9]*)$`)
	datePattern     = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:?[0-9]{2})$`)
)

type playlistWindow struct {
	first, next uint64 // next is exclusive
	stamp       string
	names       [MaxAssets]string
}

// Keep this allowlist limited to the scratch FFmpeg live TS producer. In
// particular, no generic comments, EXTINF titles, or discontinuities from a
// second producer run can cross the pipe.
func parsePlaylist(text string) (p playlistWindow, ok bool) {
	if !strings.HasSuffix(text, "\n") {
		return p, false
	}
	var header, target, version, sequence, independent, pending, dated bool
	for line := range strings.SplitSeq(text, "\n") {
		line = strings.TrimSuffix(line, "\r")
		if !header {
			if line != "#EXTM3U" {
				return p, false
			}
			header = true
			continue
		}
		n := p.next - p.first
		inHeader := !pending && n == 0
		switch {
		case line == "":
		case inHeader && !target && strings.HasPrefix(line, targetTag):
			value, ok := decimal(strings.TrimPrefix(line, targetTag))
			if !ok || value == 0 {
				return p, false
			}
			target = true
		case inHeader && !version && strings.HasPrefix(line, versionTag):
			value, ok := decimal(strings.TrimPrefix(line, versionTag))
			if !ok || value == 0 {
				return p, false
			}
			version = true
		case inHeader && !sequence && strings.HasPrefix(line, sequenceTag):
			value, ok := decimal(strings.TrimPrefix(line, sequenceTag))
			if !ok {
				return p, false
			}
			p.first, p.next, sequence = value, value, true
		case inHeader && !independent && line == "#EXT-X-INDEPENDENT-SEGMENTS":
			independent = true
		case target && sequence && !pending && n < MaxAssets && strings.HasPrefix(line, infTag):
			v, ok := strings.CutSuffix(strings.TrimPrefix(line, infTag), ",")
			seconds, err := strconv.ParseFloat(v, 64)
			if !ok || err != nil || seconds <= 0 || !durationPattern.MatchString(v) {
				return p, false
			}
			pending = true
		case pending && !dated && strings.HasPrefix(line, dateTag):
			if !validProgramDate(strings.TrimPrefix(line, dateTag)) {
				return p, false
			}
			dated = true
		case pending && p.next < math.MaxUint64:
			stamp, ok := segmentStamp(line, p.next)
			if !ok || (p.stamp != "" && stamp != p.stamp) {
				return p, false
			}
			p.stamp, p.names[n] = stamp, line
			p.next++
			pending, dated = false, false
		default:
			return p, false
		}
	}
	return p, p.next > p.first && !pending
}

func decimal(text string) (uint64, bool) {
	n, err := strconv.ParseUint(text, 10, 64)
	return n, err == nil && strconv.FormatUint(n, 10) == text
}

func segmentStamp(name string, sequence uint64) (string, bool) {
	if len(name) > MaxNameBytes {
		return "", false
	}
	stamp, ok := strings.CutPrefix(name, "seg_"+strconv.FormatUint(sequence, 10)+"_")
	if !ok {
		return "", false
	}
	stamp, ok = strings.CutSuffix(stamp, ".ts")
	if !ok || !stampPattern.MatchString(stamp) {
		return "", false
	}
	_, epoch, _ := strings.Cut(stamp, "-")
	_, ok = decimal(epoch)
	return stamp, ok
}

func validProgramDate(value string) bool {
	if !datePattern.MatchString(value) {
		return false
	}
	_, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		_, err = time.Parse("2006-01-02T15:04:05Z0700", value)
	}
	return err == nil
}

type hlsState struct {
	stamp       string
	first, next uint64
	digests     [MaxAssets][sha256.Size]byte
}

func (s *hlsState) accept(snap *Snapshot) error {
	p, ok := parsePlaylist(snap.Playlist)
	if !ok || p.next-p.first != uint64(len(snap.Assets)) ||
		(s.stamp != "" && (p.stamp != s.stamp || p.first < s.first || p.next <= s.next)) {
		return ErrSnapshot
	}
	var seen [MaxAssets]bool
	var digests [MaxAssets][sha256.Size]byte
	for _, a := range snap.Assets {
		i := -1
		for j, name := range p.names[:len(snap.Assets)] {
			if name == a.Name {
				i = j
				break
			}
		}
		if i < 0 || seen[i] || !validTS(a.TS) {
			return ErrSnapshot
		}
		seen[i] = true
		digests[i] = sha256.Sum256(a.TS)
		// Published basenames are immutable even while the playlist grows.
		if seq := p.first + uint64(i); seq < s.next && digests[i] != s.digests[seq-s.first] {
			return ErrSnapshot
		}
	}
	*s = hlsState{stamp: p.stamp, first: p.first, next: p.next, digests: digests}
	return nil
}

// Check complete 188-byte TS packet framing, not decoding or proof of media
// content. This cannot tell whether an entire final packet was omitted.
func validTS(data []byte) bool {
	const packetSize = 188
	if len(data) == 0 || len(data)%packetSize != 0 {
		return false
	}
	for len(data) != 0 {
		p := data[:packetSize]
		if p[0] != 0x47 || p[1]&0x80 != 0 || p[3]&0xc0 != 0 {
			return false
		}
		switch p[3] & 0x30 {
		case 0x10: // payload only
		case 0x20: // adaptation field only
			if p[4] != 183 {
				return false
			}
		case 0x30: // adaptation field and payload
			if p[4] >= 183 {
				return false
			}
		default:
			return false
		}
		data = data[packetSize:]
	}
	return true
}
