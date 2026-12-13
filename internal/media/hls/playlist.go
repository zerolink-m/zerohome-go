package hls

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	maxPlaylistBytes = 1 << 20
	mediaSequenceTag = "#EXT-X-MEDIA-SEQUENCE:"
)

var decimalDuration = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?$`)

type playlist struct {
	text        string
	first, next uint64
	names       []string
	afterSeq    int // byte index after the media-sequence line
	firstEXTINF int // byte index of the first EXTINF tag
	lineEnding  string
}

// parse accepts the local, single-variant TS producer format, not arbitrary
// HLS. In particular no URI-bearing tags (e.g. KEY, MAP, or master-playlist
// tags) may slip through validation of the segment lines.
func (r *Run) parse(text string, window int) (playlist, error) {
	invalid := func(reason string) (playlist, error) {
		return playlist{}, fmt.Errorf("%w: %s", ErrInvalidPlaylist, reason)
	}
	if len(text) > maxPlaylistBytes || !strings.HasSuffix(text, "\n") || !utf8.ValidString(text) {
		return invalid("expected a complete UTF-8 snapshot within the size limit")
	}
	p := playlist{text: text, lineEnding: "\n"}
	if strings.HasPrefix(text, "#EXTM3U\r\n") {
		p.lineEnding = "\r\n"
	}
	var haveTarget, haveVersion, independent, pending, ended bool
	offset := 0
	for raw := range strings.SplitAfterSeq(text, "\n") {
		if raw == "" {
			break
		}
		pos := offset
		offset += len(raw)
		line := strings.TrimSuffix(strings.TrimSuffix(raw, "\n"), "\r")
		if strings.ContainsFunc(line, unicode.IsControl) {
			return invalid("control character")
		}
		if pos == 0 {
			if line != "#EXTM3U" {
				return invalid("missing EXTM3U header")
			}
			continue
		}
		if line == "" {
			continue
		}
		if ended {
			return invalid("content after ENDLIST")
		}
		header := p.firstEXTINF == 0
		switch {
		case strings.HasPrefix(line, mediaSequenceTag):
			first, ok := decimalUint(strings.TrimPrefix(line, mediaSequenceTag))
			if !header || p.afterSeq != 0 || !ok || first < r.start {
				return invalid("invalid media sequence")
			}
			p.first, p.next, p.afterSeq = first, first, offset
		case strings.HasPrefix(line, "#EXT-X-TARGETDURATION:"):
			if n, ok := decimalUint(strings.TrimPrefix(line, "#EXT-X-TARGETDURATION:")); !header || haveTarget || !ok || n == 0 {
				return invalid("invalid target duration")
			}
			haveTarget = true
		case strings.HasPrefix(line, "#EXT-X-VERSION:"):
			if n, ok := decimalUint(strings.TrimPrefix(line, "#EXT-X-VERSION:")); !header || haveVersion || !ok || n == 0 {
				return invalid("invalid version")
			}
			haveVersion = true
		case line == "#EXT-X-INDEPENDENT-SEGMENTS" && header && !independent:
			independent = true
		case strings.HasPrefix(line, "#EXT-X-PROGRAM-DATE-TIME:"):
			// Preserve the producer's timestamp verbatim (FFmpeg may emit +HHMM).
		case strings.HasPrefix(line, "#EXTINF:"):
			duration, _, comma := strings.Cut(strings.TrimPrefix(line, "#EXTINF:"), ",")
			if pending || !comma || !decimalDuration.MatchString(duration) {
				return invalid("invalid EXTINF")
			}
			if d, err := strconv.ParseFloat(duration, 64); err != nil || d <= 0 {
				return invalid("invalid segment duration")
			}
			if header {
				p.firstEXTINF = pos
			}
			pending = true
		case line == "#EXT-X-ENDLIST" && !pending:
			ended = true
		case !strings.HasPrefix(line, "#"):
			if !pending || p.afterSeq == 0 || len(p.names) == window {
				return invalid("unexpected segment entry")
			}
			if p.next == math.MaxUint64 {
				return playlist{}, ErrSequenceExhausted
			}
			name := r.segmentName(p.next)
			if line != name {
				return invalid("segment name does not match the run and media sequence")
			}
			p.names = append(p.names, name)
			p.next++
			pending = false
		default:
			return invalid("unsupported tag")
		}
	}
	if !haveTarget || pending || len(p.names) == 0 {
		return invalid("missing target duration or complete segments")
	}
	return p, nil
}

func decimalUint(s string) (uint64, bool) {
	if strings.ContainsFunc(s, func(r rune) bool { return r < '0' || r > '9' }) {
		return 0, false
	}
	n, err := strconv.ParseUint(s, 10, 64)
	return n, err == nil
}

func (p playlist) render(r *Run) string {
	if r.epoch == 0 {
		return p.text
	}
	discSequence := r.epoch
	firstOfRun := p.first == r.start
	if firstOfRun {
		discSequence--
	}
	var b strings.Builder
	b.WriteString(p.text[:p.afterSeq])
	if discSequence > 0 {
		fmt.Fprintf(&b, "#EXT-X-DISCONTINUITY-SEQUENCE:%d%s", discSequence, p.lineEnding)
	}
	if firstOfRun {
		b.WriteString(p.text[p.afterSeq:p.firstEXTINF])
		b.WriteString("#EXT-X-DISCONTINUITY" + p.lineEnding)
		b.WriteString(p.text[p.firstEXTINF:])
	} else {
		b.WriteString(p.text[p.afterSeq:])
	}
	return b.String()
}
