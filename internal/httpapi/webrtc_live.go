package httpapi

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/relay"
	"github.com/zerolink-m/zerohome-go/internal/media/webrtcpeer"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

var errLiveUnavailable = errors.New("live WebRTC source unavailable")

// LiveWebRTC binds one trusted encoder to the same worker lease and ingest
// generation as its input. Authorize must check current camera eligibility
// and viewer access, honor cancellation, and never start media. The worker
// must fence LeaseContext on lease loss/expiry (including failed renewals).
type LiveWebRTC struct {
	Producer       relay.Producer
	NodeID, Holder string
	Authorize      func(context.Context, int64, WebRTCAccess) error
	Audio          bool
}

// WebRTCEncoderInput is a capability for one camera and generation only.
// Give it only to that encoder; never reuse it across worker restarts.
type WebRTCEncoderInput struct{ source *liveWebRTCSource }

type liveWebRTCSource struct {
	hub        *ingest.Hub
	generation uint64
	encoding   bool
	stop       context.CancelFunc
	camera     int64
	lease      context.Context
	ended      <-chan struct{}
	authorize  func(context.Context, int64, WebRTCAccess) error
	audio      bool
	mu         sync.Mutex
	viewers    map[*liveWebRTCPeer]struct{}
}

// NewWithLiveWebRTC opts into the existing HTTP signaling route. It opens no
// listener, resolves no camera URLs and uses only the loopback Pion transport.
// Normal constructors leave the route disabled. Rebuild on ownership change.
func NewWithLiveWebRTC(version string, repo SessionRepository, auth AuthConfig, media MediaConfig, live LiveWebRTC) (http.Handler, *WebRTCEncoderInput, error) {
	h, err := NewWithAccountsAndMedia(version, repo, auth, media)
	if err != nil {
		return nil, nil, err
	}
	return h.(*server).bindLiveWebRTC(live)
}

func (srv *server) bindLiveWebRTC(live LiveWebRTC) (http.Handler, *WebRTCEncoderInput, error) {
	p := live.Producer
	l := p.Lease
	if stream := srv.fixtureCameraStream; stream != nil && (stream.id != l.ResourceID || stream.hub != p.Hub) {
		return nil, nil, errLiveUnavailable
	}
	if live.Authorize == nil || p.Hub == nil || p.LeaseContext == nil || p.LeaseContext.Done() == nil ||
		strings.TrimSpace(live.NodeID) == "" || strings.TrimSpace(live.Holder) == "" || l.OwnerNodeID != live.NodeID || l.Holder != live.Holder ||
		l.Function != "ingest" || l.ResourceID <= 0 || l.Generation <= 0 || l.ExpiresAt <= time.Now().Unix() {
		return nil, nil, errLiveUnavailable
	}
	gen := p.Hub.Generation()
	s := &liveWebRTCSource{camera: l.ResourceID, lease: p.LeaseContext, ended: gen.Ended, authorize: live.Authorize,
		audio: live.Audio, viewers: make(map[*liveWebRTCPeer]struct{})}
	if gen.Ended == nil || gen.ID != p.Generation || !s.valid() {
		return nil, nil, errLiveUnavailable
	}
	s.hub, s.generation = p.Hub, gen.ID
	s.lease, s.stop = context.WithCancel(s.lease)
	srv.webRTCSource = s
	return srv, &WebRTCEncoderInput{s}, nil
}

func (s *liveWebRTCSource) valid() bool {
	select {
	case <-s.ended:
		return false
	default:
		return s.lease.Err() == nil
	}
}

func (s *liveWebRTCSource) Authorize(ctx context.Context, id int64, a WebRTCAccess) error {
	if id != s.camera || !s.valid() || ctx.Err() != nil {
		return errLiveUnavailable
	}
	if a.Share.ID != 0 {
		if a.Principal != (store.Principal{}) || a.Share.ShareScope != (store.ShareScope{Type: "stream", DeviceType: "cams", DeviceID: id}) {
			return errLiveUnavailable
		}
	} else if a.Principal.UserID <= 0 || a.Principal.SessionID <= 0 {
		return errLiveUnavailable
	}
	auth, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(s.lease, cancel)
	defer stop()
	if err := s.authorize(auth, id, a); err != nil {
		return err
	}
	if !s.valid() {
		return errLiveUnavailable
	}
	return auth.Err()
}

// RunVP8 binds an isolated worker's encoder (vp8encoder.Run) to this
// capability once. Only worker startup may call it, never signaling or HTTP
// handlers. The encoder must honor ctx and join its pumps before returning.
// Termination fences this source and all peers, not the shared ingest lease.
func (in *WebRTCEncoderInput) RunVP8(ctx context.Context, encode func(context.Context, *ingest.Subscription, func([]byte, time.Duration) error) error) error {
	if encode == nil {
		return errLiveUnavailable
	}
	return in.RunAV(ctx, func(run context.Context, sub *ingest.Subscription, video func([]byte, time.Duration) error, _ func([]byte) error) error {
		return encode(run, sub, video)
	})
}

// RunAV has the same worker-only lifecycle as RunVP8. Pass vp8encoder.RunAV
// to extract Opus when LiveWebRTC.Audio is enabled; otherwise audio is nil.
func (in *WebRTCEncoderInput) RunAV(ctx context.Context, encode func(context.Context, *ingest.Subscription, func([]byte, time.Duration) error, func([]byte) error) error) error {
	s := in.source
	s.mu.Lock()
	if encode == nil || s.encoding || !s.valid() || ctx.Err() != nil {
		s.mu.Unlock()
		return errLiveUnavailable
	}
	s.encoding = true
	s.mu.Unlock()
	defer s.stop()
	sub, ok := s.hub.SubscribeGeneration(s.generation)
	if !ok {
		return errLiveUnavailable
	}
	defer sub.Close()
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(s.lease, cancel)
	defer stop()
	go func() {
		select {
		case <-s.ended:
			cancel()
		case <-run.Done():
		}
	}()
	var audio func([]byte) error
	if s.audio {
		audio = func(data []byte) error {
			if err := run.Err(); err != nil {
				return err
			}
			return in.WriteOpus(data)
		}
	}
	return encode(run, sub, func(data []byte, duration time.Duration) error {
		if err := run.Err(); err != nil {
			return err
		}
		return in.WriteVP8(data, duration)
	}, audio)
}

// WriteVP8 copies one complete frame. Each viewer starts at a keyframe;
// after queue overflow ignore dependent frames until another keyframe.
func (in *WebRTCEncoderInput) WriteVP8(data []byte, duration time.Duration) error {
	if !webrtcpeer.ValidVideo(data, duration) {
		return webrtcpeer.ErrInvalidFrame
	}
	s := in.source
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.valid() {
		return errLiveUnavailable
	}
	var frame webrtcpeer.EncodedFrame
	for p := range s.viewers {
		if !p.ready || p.needKey && data[0]&1 != 0 {
			continue
		}
		if frame.Data == nil {
			frame = webrtcpeer.EncodedFrame{Data: bytes.Clone(data), Duration: duration}
		}
		select {
		case p.video <- frame:
			p.needKey = false
		default:
			p.needKey = true
		}
	}
	return nil
}

// WriteOpus copies one 20 ms mono packet. A slow viewer never stalls the
// encoder. Peer.Play fills missing audio slots with silence.
func (in *WebRTCEncoderInput) WriteOpus(data []byte) error {
	s := in.source
	if !s.audio {
		return webrtcpeer.ErrAudioDisabled
	}
	if len(data) == 0 || len(data) > webrtcpeer.MaxAudioFrameBytes {
		return webrtcpeer.ErrInvalidAudioFrame
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.valid() {
		return errLiveUnavailable
	}
	var packet []byte
	for p := range s.viewers {
		if p.needKey {
			continue
		}
		if packet == nil {
			packet = bytes.Clone(data)
		}
		select {
		case p.audio <- packet:
		default:
		}
	}
	return nil
}

type liveWebRTCPeer struct {
	*webrtcpeer.Peer
	video          chan webrtcpeer.EncodedFrame
	audio          chan []byte
	ready, needKey bool // under source.mu
	cancel         context.CancelFunc
	done           chan struct{}
	closeErr       error
}

func (s *liveWebRTCSource) Open(ctx context.Context, id int64, first func()) (WebRTCPeer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if id != s.camera || !s.valid() || ctx.Err() != nil || len(s.viewers) >= 4 {
		return nil, errLiveUnavailable
	}
	// The HTTP setup context expires immediately after the offer. Close
	// owns subsequent disconnects; the worker independently fences media.
	play, cancel := context.WithTimeout(s.lease, webRTCWSLifetime)
	peer, err := webrtcpeer.New(webrtcpeer.Options{EnableAudio: s.audio, OnFirstVideoFrame: first,
		CanWrite: func() bool { return play.Err() == nil && s.valid() }})
	if err != nil {
		cancel()
		return nil, err
	}
	p := &liveWebRTCPeer{Peer: peer, cancel: cancel, done: make(chan struct{}), needKey: true, video: make(chan webrtcpeer.EncodedFrame, 2)}
	if s.audio {
		p.audio = make(chan []byte, 4)
	}
	s.viewers[p] = struct{}{}
	go func() {
		select {
		case <-s.ended:
			cancel()
		case <-play.Done():
		}
	}()
	go func() {
		if peer.WaitConnected(play) == nil {
			// Never accumulate stale samples while waiting for an answer.
			s.mu.Lock()
			p.ready = true
			s.mu.Unlock()
			_ = peer.Play(play, p.video, p.audio)
		}
		cancel()
		p.closeErr = peer.Close()
		s.mu.Lock()
		delete(s.viewers, p)
		s.mu.Unlock()
		close(p.done)
	}()
	return p, nil
}

func (p *liveWebRTCPeer) Done() <-chan struct{} { return p.done }
func (p *liveWebRTCPeer) Close() error {
	p.cancel()
	<-p.done
	return p.closeErr
}
