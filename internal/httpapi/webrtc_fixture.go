//go:build webrtc_fixture

package httpapi

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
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

type webRTCFixtureFrame struct {
	data             []byte
	offset, duration time.Duration
}

// webRTCFixtureSource is a test-only source for one synthetic camera. Each
// Open replays the same immutable VP8 frames on a new loopback-only peer.
// As with any WebRTCSource, the handler gates Open on Authorize for each request;
// Open is a trusted internal call, not a second credential check.
type webRTCFixtureSource struct {
	cameraID  int64
	authorize func(context.Context, int64, WebRTCAccess) error
	frames    []webRTCFixtureFrame
	lifetime  time.Duration
}

var _ WebRTCSource = (*webRTCFixtureSource)(nil)

// newWebRTCFixtureSource validates and owns a bounded in-memory copy of a
// caller-supplied synthetic VP8 IVF fixture. It does not decode VP8, open any
// paths or start any processes. authorize must honor its context.
// lifetime starts at Open and includes negotiation as well as playback.
func newWebRTCFixtureSource(cameraID int64, fixture []byte, authorize func(context.Context, int64, WebRTCAccess) error, lifetime time.Duration) (*webRTCFixtureSource, error) {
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
	return &webRTCFixtureSource{cameraID: cameraID, authorize: authorize, frames: frames, lifetime: lifetime}, nil
}

func readWebRTCFixture(fixture []byte) ([]webRTCFixtureFrame, error) {
	src := bytes.NewReader(fixture)
	r, err := ivf.NewReader(src)
	if err != nil {
		return nil, err
	}
	header := r.Header()
	var frames []webRTCFixtureFrame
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
			frames[len(frames)-1].duration = webRTCFixtureTickDuration(ticks - prev)
		}
		frames = append(frames, webRTCFixtureFrame{data: frame.Data, offset: webRTCFixtureTickDuration(ticks)})
		prev = ticks
	}
	if len(frames) == 0 {
		return nil, io.ErrUnexpectedEOF
	}
	// With no next timestamp, carry forward the previous interval. A lone
	// frame uses one nominal 30 fps interval; neither affects a later packet.
	last := len(frames) - 1
	frames[last].duration = time.Second / 30
	if last > 0 {
		frames[last].duration = frames[last-1].duration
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
	peer, err := webrtcpeer.New(webrtcpeer.Options{OnFirstVideoFrame: onFirstVideoFrame})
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
	go p.run(playback, s.frames)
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

func (p *webRTCFixturePeer) Close() error {
	p.cancel()
	<-p.done
	return p.closeErr
}

func (p *webRTCFixturePeer) run(ctx context.Context, frames []webRTCFixtureFrame) {
	defer close(p.done)
	defer func() { p.closeErr = p.peer.Close() }()
	defer p.cancel()
	if err := p.peer.WaitConnected(ctx); err != nil {
		return
	}
	start := time.Now()
	for _, frame := range frames {
		if delay := time.Until(start.Add(frame.offset)); delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return
			}
		}
		if ctx.Err() != nil || p.peer.WriteVideoFrame(frame.data, frame.duration) != nil {
			return
		}
	}
}
