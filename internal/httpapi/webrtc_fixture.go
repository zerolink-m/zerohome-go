//go:build webrtc_fixture

package httpapi

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ivf"
	"github.com/zerolink-m/zerohome-go/internal/media/webrtcpeer"
	"github.com/zerolink-m/zerohome-go/internal/media/webrtcsignal"
)

const (
	webRTCFixtureMaxBytes    = 8 << 20
	webRTCFixtureMaxFrames   = 900
	webRTCFixtureMaxLifetime = 30 * time.Second
	webRTCFixtureClockRate   = 90_000
)

var errWebRTCFixtureUnavailable = errors.New("synthetic WebRTC camera unavailable")

// webRTCFixtureSource is a test-only source for one synthetic camera. Each
// Open replays the same immutable VP8 frames on a new loopback-only peer.
// As with any WebRTCSource, the handler gates Open on Authorize for each request;
// Open is a trusted internal call, not a second credential check.
type webRTCFixtureSource struct {
	cameraID  int64
	authorize func(context.Context, int64, WebRTCAccess) error
	frames    []webrtcpeer.EncodedFrame
	audio     [][]byte
	lifetime  time.Duration
}

var _ WebRTCSource = (*webRTCFixtureSource)(nil)

// newWebRTCFixtureSource validates and owns a bounded in-memory copy of a
// caller-supplied synthetic VP8 IVF fixture and optional 20 ms Opus packets.
// It does not decode VP8, open paths or start processes. authorize must honor
// its context.
// lifetime starts at Open and includes negotiation as well as playback.
func newWebRTCFixtureSource(cameraID int64, fixture []byte, authorize func(context.Context, int64, WebRTCAccess) error, lifetime time.Duration, opus ...[]byte) (*webRTCFixtureSource, error) {
	if cameraID <= 0 || authorize == nil {
		return nil, errors.New("WebRTC fixture requires a camera ID and authorization callback")
	}
	if lifetime <= 0 || lifetime > webRTCFixtureMaxLifetime {
		return nil, fmt.Errorf("WebRTC fixture lifetime must be in (0, %s]", webRTCFixtureMaxLifetime)
	}
	if len(fixture) > webRTCFixtureMaxBytes {
		return nil, fmt.Errorf("WebRTC fixture exceeds %d bytes", webRTCFixtureMaxBytes)
	}
	frames, err := readWebRTCFixture(fixture)
	if err != nil {
		return nil, fmt.Errorf("read WebRTC fixture: %w", err)
	}
	if len(opus) > int(webRTCFixtureMaxLifetime/webrtcpeer.AudioFrameDuration) {
		return nil, errors.New("too many WebRTC fixture audio packets")
	}
	audio := make([][]byte, len(opus))
	for i, packet := range opus {
		if len(packet) > webrtcpeer.MaxAudioFrameBytes {
			return nil, webrtcpeer.ErrInvalidAudioFrame
		}
		audio[i] = bytes.Clone(packet)
	}
	return &webRTCFixtureSource{cameraID: cameraID, authorize: authorize, frames: frames, audio: audio, lifetime: lifetime}, nil
}

func readWebRTCFixture(fixture []byte) ([]webrtcpeer.EncodedFrame, error) {
	src := bytes.NewReader(fixture)
	r, err := ivf.NewReader(src)
	if err != nil {
		return nil, err
	}
	header := r.Header()
	var frames []webrtcpeer.EncodedFrame
	var first, prev uint64
	for src.Len() > 0 {
		if len(frames) == webRTCFixtureMaxFrames {
			return nil, fmt.Errorf("exceeds %d frames", webRTCFixtureMaxFrames)
		}
		frame, err := r.ReadFrame()
		if err != nil {
			return nil, err
		}
		if len(frames) == 0 {
			first = frame.Timestamp
		}
		if frame.Timestamp < first {
			return nil, errors.New("timestamps must increase by at least one RTP tick")
		}
		ticks, err := header.Ticks90k(frame.Timestamp - first)
		if err != nil {
			return nil, err
		}
		if ticks > uint64(webRTCFixtureMaxLifetime/time.Second)*webRTCFixtureClockRate {
			return nil, errors.New("playback timeline exceeds fixture lifetime limit")
		}
		if len(frames) != 0 {
			if ticks <= prev {
				return nil, errors.New("timestamps must increase by at least one RTP tick")
			}
			frames[len(frames)-1].Duration = webRTCFixtureTickDuration(ticks - prev)
		}
		frames = append(frames, webrtcpeer.EncodedFrame{Data: frame.Data})
		prev = ticks
	}
	if len(frames) == 0 {
		return nil, io.ErrUnexpectedEOF
	}
	// With no next timestamp, carry forward the previous interval. A lone
	// frame uses one nominal 30 fps interval; neither affects a later packet.
	last := len(frames) - 1
	frames[last].Duration = time.Second / 30
	if last > 0 {
		frames[last].Duration = frames[last-1].Duration
	}
	return frames, nil
}

func webRTCFixtureTickDuration(ticks uint64) time.Duration {
	if ticks == 0 {
		return 0
	}
	// Use the first ns strictly above the tick boundary. Pion converts via
	// float64 and floors; even an exact ns boundary may round slightly down.
	return time.Duration(ticks*uint64(time.Second)/webRTCFixtureClockRate + 1)
}

func (s *webRTCFixtureSource) Authorize(ctx context.Context, cameraID int64, access WebRTCAccess) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if cameraID <= 0 || cameraID != s.cameraID || s.authorize == nil {
		return errWebRTCFixtureUnavailable
	}
	if err := s.authorize(ctx, cameraID, access); err != nil {
		return err
	}
	return ctx.Err()
}

func (s *webRTCFixtureSource) Open(ctx context.Context, cameraID int64, onFirstVideoFrame func()) (WebRTCPeer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cameraID <= 0 || cameraID != s.cameraID || len(s.frames) == 0 {
		return nil, errWebRTCFixtureUnavailable
	}
	peer, err := webrtcpeer.New(webrtcpeer.Options{Replay: true, EnableAudio: len(s.audio) > 0, OnFirstVideoFrame: onFirstVideoFrame})
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		_ = peer.Close()
		return nil, err
	}
	// runWebRTCWS cancels the startup context after sending the offer. The
	// peer has a separate finite lifetime and its owner must call Close.
	playback, cancel := context.WithTimeout(context.Background(), s.lifetime)
	p := &webRTCFixturePeer{peer: peer, cancel: cancel, done: make(chan struct{})}
	go p.run(playback, s.frames, s.audio)
	return p, nil
}

type webRTCFixturePeer struct {
	peer     *webrtcpeer.Peer
	cancel   context.CancelFunc
	done     chan struct{}
	closeErr error // published by closing done
}

var _ WebRTCPeer = (*webRTCFixturePeer)(nil)

func (p *webRTCFixturePeer) CreateOffer(ctx context.Context) (webrtcsignal.Message, error) {
	return p.peer.CreateOffer(ctx)
}

func (p *webRTCFixturePeer) HandleSignal(msg webrtcsignal.Message) error {
	return p.peer.HandleSignal(msg)
}

func (p *webRTCFixturePeer) BindConnectionCounter(counter *atomic.Int64) {
	p.peer.BindConnectionCounter(counter)
}

func (p *webRTCFixturePeer) Close() error {
	p.cancel()
	<-p.done
	return p.closeErr
}

func (p *webRTCFixturePeer) run(ctx context.Context, frames []webrtcpeer.EncodedFrame, packets [][]byte) {
	defer close(p.done)
	defer func() { p.closeErr = p.peer.Close() }()
	var producers sync.WaitGroup
	defer producers.Wait()
	defer p.cancel() // Release blocked sends before joining producers.
	if err := p.peer.WaitConnected(ctx); err != nil {
		return
	}
	video := feedWebRTCFixture(ctx, &producers, frames)
	audio := feedWebRTCFixture(ctx, &producers, packets)
	_ = p.peer.Play(ctx, video, audio)
}

// Prime each enabled track before Play so the first audio slot doesn't depend
// on goroutine scheduling. The immutable fixture buffers are never modified.
func feedWebRTCFixture[T any](ctx context.Context, producers *sync.WaitGroup, frames []T) <-chan T {
	if len(frames) == 0 {
		return nil
	}
	out := make(chan T, 1)
	out <- frames[0]
	producers.Go(func() {
		defer close(out)
		for _, frame := range frames[1:] {
			select {
			case <-ctx.Done():
				return
			case out <- frame:
			}
		}
	})
	return out
}
