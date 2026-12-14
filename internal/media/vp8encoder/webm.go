package vp8encoder

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math/bits"
	"os"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/ivf"
)

var errWebM = errors.New("vp8: invalid live WebM output")

// Only for the fixed FFmpeg muxer above, not a general WebM demuxer. The
// Segment has unknown length; each Cluster has a finite size, millisecond
// timecodes and unlaced SimpleBlocks in explicit -map order.
const (
	segmentID  = 0x18538067
	clusterID  = 0x1f43b675
	timecodeID = 0xe7
	blockID    = 0xa3
	opusBytes  = 32000 / 8 / 50 // 32 kb/s CBR, 20 ms
)

func vint(r io.Reader, id bool) (int64, error) {
	var b [8]byte
	if _, err := io.ReadFull(r, b[:1]); err != nil {
		return 0, io.ErrUnexpectedEOF
	}
	n := bits.LeadingZeros8(b[0]) + 1
	if n > 8 || id && n > 4 {
		return 0, errWebM
	}
	if !id {
		b[0] &^= 1 << (8 - n)
	}
	if _, err := io.ReadFull(r, b[1:n]); err != nil {
		return 0, io.ErrUnexpectedEOF
	}
	return int64(binary.BigEndian.Uint64(b[:]) >> (8 * (8 - n))), nil
}

func element(r io.Reader) (id, size int64, err error) {
	if id, err = vint(r, true); err == nil {
		size, err = vint(r, false)
	}
	return
}

func readWebM(r io.Reader, emit func(bool, int64, []byte) error) error {
	seenSegment, seenCluster := false, false
	headerBudget := int64(1 << 20)
	for {
		id, size, err := element(r)
		if err != nil {
			return err
		}
		if id == segmentID && !seenSegment {
			seenSegment = true
			continue
		}
		if id != clusterID {
			headerBudget -= size + 12 // include the largest possible element header
			if headerBudget < 0 || seenCluster {
				return errWebM
			}
			if _, err := io.CopyN(io.Discard, r, size); err != nil {
				return err
			}
			continue
		}
		if !seenSegment || size > 4*ivf.MaxFrameBytes {
			return errWebM
		}
		seenCluster = true
		cluster := &io.LimitedReader{R: r, N: size}
		stamp := int64(-1)
		for cluster.N > 0 {
			id, n, err := element(cluster)
			if err != nil || n > cluster.N {
				return errWebM
			}
			if id == timecodeID && stamp == -1 && n > 0 && n <= 6 {
				var b [8]byte
				if _, err := io.ReadFull(cluster, b[8-n:]); err != nil {
					return err
				}
				stamp = int64(binary.BigEndian.Uint64(b[:]))
				continue
			}
			if id != blockID || stamp < 0 || n <= 4 || n > ivf.MaxFrameBytes+4 {
				return errWebM
			}
			var h [4]byte
			if _, err := io.ReadFull(cluster, h[:]); err != nil {
				return err
			}
			isVideo := h[0] == 0x81
			if h[3]&6 != 0 || !isVideo && (h[0] != 0x82 || n != opusBytes+4) {
				return errWebM
			}
			data := make([]byte, n-4)
			if _, err := io.ReadFull(cluster, data); err != nil {
				return err
			}
			pts := stamp + int64(int16(binary.BigEndian.Uint16(h[1:3])))
			if !isVideo && data[0]&4 != 0 { // Opus TOC stereo bit
				return errWebM
			}
			if err := emit(isVideo, pts, data); err != nil {
				return err
			}
		}
	}
}

// Maintain a single clock for both tracks. Rebase after input stalls rather
// than sending a catch-up burst, and never let audio mask stalled video.
func webmFrames(ctx context.Context, src *os.File, sub *ingest.Subscription, video func([]byte, time.Duration) error, audio func([]byte) error) error {
	deadline := time.Now().Add(progressTimeout)
	if err := src.SetReadDeadline(deadline); err != nil {
		return err
	}
	var origin time.Time
	var first, lastVideo int64
	return readWebM(bufio.NewReader(src), func(isVideo bool, pts int64, data []byte) error {
		if origin.IsZero() {
			if !isVideo { // No peer can play audio before the first keyframe.
				return nil
			}
			origin, first = time.Now(), pts
		} else if isVideo && pts-lastVideo != 50 || pts > lastVideo+progressTimeout.Milliseconds() {
			return errWebM
		} else if pts < lastVideo-50 {
			// Late audio was already replaced by silence. Don't shift the clock.
			return nil
		}
		due := origin.Add(time.Duration(pts-first) * time.Millisecond)
		if due.After(deadline) {
			return os.ErrDeadlineExceeded
		}
		if delay := time.Until(due); delay > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(delay):
			}
		} else if delay < -50*time.Millisecond {
			origin = origin.Add(-delay)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := sub.Err(); err != nil {
			return err
		}
		if time.Now().After(deadline) {
			return os.ErrDeadlineExceeded
		}
		if !isVideo {
			return audio(data)
		}
		lastVideo = pts
		deadline = time.Now().Add(progressTimeout)
		if err := src.SetReadDeadline(deadline); err != nil {
			return err
		}
		return video(data, 50*time.Millisecond)
	})
}
