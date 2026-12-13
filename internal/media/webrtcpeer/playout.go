package webrtcpeer

import (
	"context"
	"time"

	"github.com/pion/webrtc/v4"
)

// EncodedFrame is one complete encoded frame and its nominal playout time.
type EncodedFrame struct {
	Data     []byte
	Duration time.Duration
}

// Play paces a connected peer's tracks until video drains, cancellation, or
// peer shutdown. Use one Play call instead of concurrent direct frame writes.
// Senders transfer ownership of each buffer and should use unbuffered or small
// channels: only frames received here are covered by the backlog limits.
// Video accepts VP8 frames. Audio accepts 20 ms mono Opus packets.
// Missing, empty, oversized or exhausted audio
// becomes silence; pass nil for no source. Transport errors are still fatal.
func (p *Peer) Play(ctx context.Context, video <-chan EncodedFrame, audio <-chan []byte) error {
	if p.isClosed() {
		return ErrClosed
	}
	if audio != nil && p.audio == nil {
		return ErrAudioDisabled
	}
	if p.pc.ConnectionState() != webrtc.PeerConnectionStateConnected {
		return ErrNotConnected
	}
	return play(ctx, p, p.closed, p.failed, p.audio != nil, p.options.Replay, video, audio)
}

type frameWriter interface {
	writeVideo(data []byte, duration, gap time.Duration) error
	writeAudio(data []byte, gap time.Duration) error
}

// Like audio.py and track.py, tolerate one decoded fragment in addition
// to the live latency budget. Also bound memory for large or tiny VP8 frames.
const (
	burstGap      = 50 * time.Millisecond
	liveLatency   = 500 * time.Millisecond
	hardBacklog   = 3 * time.Second
	maxQueueBytes = 32 << 20
	resyncAfter   = 100 * time.Millisecond
)

type backlog struct {
	frames               []EncodedFrame
	bytes                int
	span, burst, largest time.Duration
	last                 time.Time
	needKey              bool
}

func (q *backlog) push(f EncodedFrame, now time.Time, video bool) {
	if now.Sub(q.last) >= burstGap {
		q.burst = 0
	}
	q.last = now
	q.burst = min(hardBacklog, q.burst+f.Duration)
	q.largest = max(q.largest, q.burst)
	q.frames = append(q.frames, f)
	q.span += f.Duration
	q.bytes += len(f.Data)
	limit := min(hardBacklog, liveLatency+q.largest)
	for len(q.frames) > 1 && (q.span > limit || q.bytes > maxQueueBytes || len(q.frames) > 512) {
		q.pop()
		q.needKey = video
	}
	// Unlike Python's raw frames, VP8 interframes may depend on a frame
	// we just dropped. Resume only at a keyframe (frame tag bit 0 clear).
	for q.needKey && len(q.frames) > 0 {
		if q.frames[0].Data[0]&1 == 0 {
			q.needKey = false
			break
		}
		q.pop()
	}
}

func (q *backlog) pop() EncodedFrame {
	f := q.frames[0]
	q.frames[0] = EncodedFrame{}
	q.frames = q.frames[1:]
	q.bytes -= len(f.Data)
	q.span -= f.Duration
	return f
}

var silentOpus = []byte{0xf8, 0xff, 0xfe}

func play(ctx context.Context, w frameWriter, closed, failed <-chan struct{}, enableAudio, replay bool, video <-chan EncodedFrame, audio <-chan []byte) error {
	var v, a backlog
	var origin time.Time
	var nextVideo, nextAudio time.Duration
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-closed:
			return ErrClosed
		case <-failed:
			return ErrNotConnected
		default:
		}
		now := time.Now()
		if origin.IsZero() && len(v.frames) > 0 {
			origin = now
		}
		elapsed := now.Sub(origin)
		if video == nil && len(v.frames) == 0 && elapsed >= nextVideo {
			return nil
		}
		if len(v.frames) > 0 && elapsed >= nextVideo {
			f := v.pop()
			// RTP already advanced by the previous frame's nominal duration.
			// Include any additional wall time, e.g. after a source stall.
			gap := elapsed - nextVideo
			if replay {
				// Recorded timestamps are authoritative, even under timer jitter.
				gap = 0
			}
			if err := w.writeVideo(f.Data, f.Duration, gap); err != nil {
				return err
			}
			nextVideo += gap + f.Duration
			continue
		}
		if enableAudio && !origin.IsZero() && elapsed >= nextAudio {
			// If both channels were ready at startup, video may have won.
			if len(a.frames) == 0 {
				select {
				case data, ok := <-audio:
					if !ok {
						audio = nil
					} else {
						a.push(audioFrame(data), now, false)
					}
				default:
				}
			}
			data := silentOpus
			if len(a.frames) > 0 {
				data = a.pop().Data
			}
			// Count 960-sample steps through normal scheduling jitter, but
			// jump forward instead of replaying a long outage at burst speed.
			pts := nextAudio
			if elapsed-nextAudio > resyncAfter {
				pts = elapsed
			}
			if err := w.writeAudio(data, pts-nextAudio); err != nil {
				return err
			}
			nextAudio = pts + AudioFrameDuration
			continue
		}
		var wake <-chan time.Time
		videoDue := len(v.frames) != 0 || video == nil
		if !origin.IsZero() && (videoDue || enableAudio) {
			due := nextVideo
			if enableAudio && (!videoDue || nextAudio < due) {
				due = nextAudio
			}
			timer.Reset(due - elapsed)
			wake = timer.C
		}
		// Reading an entire recording eagerly would trigger the live drop policy.
		// Keep one pending frame per track and let each producer block independently.
		videoIn, audioIn := video, audio
		if replay {
			if len(v.frames) > 0 {
				videoIn = nil
			}
			if len(a.frames) > 0 {
				audioIn = nil
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-closed:
			return ErrClosed
		case <-failed:
			return ErrNotConnected
		case <-wake:
		case f, ok := <-videoIn:
			if !ok {
				video = nil
				continue
			}
			if !ValidVideo(f.Data, f.Duration) {
				return ErrInvalidFrame
			}
			v.push(f, time.Now(), true)
		case data, ok := <-audioIn:
			if !ok {
				audio = nil
				continue
			}
			a.push(audioFrame(data), time.Now(), false)
		}
	}
}

func audioFrame(data []byte) EncodedFrame {
	if len(data) == 0 || len(data) > MaxAudioFrameBytes {
		data = silentOpus
	}
	return EncodedFrame{Data: data, Duration: AudioFrameDuration}
}
