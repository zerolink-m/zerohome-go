// Package webrtcpeer is an experimental, loopback-only VP8 and optional Opus
// sender. It follows the server-offer, send-only flow of Python revision
// 2d9667fa5862e34a8cf7240a017bc40a61cc5a61 (webrtc_manager/session.py and audio.py).
// Play coordinates encoded tracks; individual writes are unpaced. The package
// does not capture or encode media, or serve WebSocket connections.
package webrtcpeer

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/ice/v4"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
	"github.com/zerolink-m/zerohome-go/internal/media/webrtcsdp"
	"github.com/zerolink-m/zerohome-go/internal/media/webrtcsignal"
)

const (
	videoClockRate       = 90_000
	audioClockRate       = 48_000
	videoMID             = "0"
	audioMID             = "1"
	maxPendingCandidates = 64 // Pinned Python limit, including end markers.
	MaxVideoFrameBytes   = 4 << 20

	// AudioFrameDuration is the pinned Python audio cadence (960 samples).
	AudioFrameDuration = 20 * time.Millisecond
	// MaxAudioFrameBytes fits one Opus packet in Pion's 1200-byte RTP budget
	// minus the 12-byte RTP header. Opus payloads are not fragmented.
	MaxAudioFrameBytes = 1200 - 12
)

var (
	ErrClosed            = errors.New("WebRTC peer closed")
	ErrNotConnected      = errors.New("WebRTC peer not connected")
	ErrInvalidFrame      = errors.New("invalid WebRTC video frame")
	ErrSignalingState    = errors.New("invalid WebRTC peer signaling state")
	ErrAudioDisabled     = errors.New("WebRTC audio disabled")
	ErrInvalidAudioFrame = errors.New("invalid WebRTC audio frame")
)

// Options controls the outgoing offer and playout. By default the SDP advertises the
// loopback candidate. HidePrivateAddresses strips that candidate, so do not
// enable it when the remote harness needs the offer's candidates to connect.
type Options struct {
	HidePrivateAddresses bool
	// EnableAudio offers mono Opus after VP8. The answer must accept both tracks.
	EnableAudio bool
	// Replay backpressures finite encoded sources and preserves their video
	// RTP intervals. The default live mode drops backlog to bound latency.
	Replay bool
	// OnFirstVideoFrame runs once after a successful video sample write, not
	// on negotiation or audio. It runs on the writer's goroutine; return promptly.
	OnFirstVideoFrame func()
	// CanWrite is an optional nonblocking ownership fence checked before
	// every sample, including queued frames and generated silence.
	CanWrite func() bool
}

// Peer owns a Pion connection with a send-only VP8 track and optionally a
// send-only Opus track. Always Close peers, including after signaling errors.
type Peer struct {
	pc      *webrtc.PeerConnection
	video   *webrtc.TrackLocalStaticSample
	audio   *webrtc.TrackLocalStaticSample
	options Options

	signalMu sync.Mutex
	offered  bool
	answered bool
	pending  []webrtc.ICECandidateInit
	writeMu  sync.Mutex

	counterMu sync.Mutex
	counter   *atomic.Int64
	counted   bool

	connected  chan struct{}
	failed     chan struct{}
	closed     chan struct{}
	rtcp       sync.WaitGroup
	closeOnce  sync.Once
	closeError error
}

func loopbackIPv4(ip net.IP) bool { return ip.To4() != nil && ip.IsLoopback() }

func newLoopbackAPI(enableAudio bool) (*webrtc.API, error) {
	var settings webrtc.SettingEngine
	settings.SetNetworkTypes([]webrtc.NetworkType{webrtc.NetworkTypeUDP4})
	settings.DisableActiveTCP(true)
	settings.SetIncludeLoopbackCandidate(true)
	settings.SetIPFilter(loopbackIPv4)
	settings.SetRemoteIPFilter(loopbackIPv4)
	settings.SetICEMulticastDNSMode(ice.MulticastDNSModeDisabled)
	var codecs webrtc.MediaEngine
	if err := codecs.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: vp8(), PayloadType: 96,
	}, webrtc.RTPCodecTypeVideo); err != nil {
		return nil, err
	}
	if enableAudio {
		if err := codecs.RegisterCodec(webrtc.RTPCodecParameters{
			RTPCodecCapability: opus(), PayloadType: 111,
		}, webrtc.RTPCodecTypeAudio); err != nil {
			return nil, err
		}
	}
	return webrtc.NewAPI(webrtc.WithSettingEngine(settings), webrtc.WithMediaEngine(&codecs)), nil
}

func vp8() webrtc.RTPCodecCapability {
	return webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: videoClockRate}
}

func opus() webrtc.RTPCodecCapability {
	// RFC 7587 requires opus/48000/2 in SDP even for mono. The fmtp
	// parameters describe the mono preference and mono source separately.
	return webrtc.RTPCodecCapability{
		MimeType: webrtc.MimeTypeOpus, ClockRate: audioClockRate, Channels: 2,
		SDPFmtpLine: "stereo=0;sprop-stereo=0",
	}
}

// New creates a peer with host ICE on IPv4 loopback only, without ICE servers
// or mDNS. It gathers candidates only when CreateOffer is called.
func New(opts Options) (*Peer, error) {
	api, err := newLoopbackAPI(opts.EnableAudio)
	if err != nil {
		return nil, err
	}
	pc, err := api.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		return nil, err
	}
	p := &Peer{
		pc: pc, options: opts, connected: make(chan struct{}),
		failed: make(chan struct{}), closed: make(chan struct{}),
	}
	p.video, err = p.addTrack(vp8(), "video", videoMID)
	if err != nil {
		_ = p.Close()
		return nil, err
	}
	if opts.EnableAudio {
		p.audio, err = p.addTrack(opus(), "audio", audioMID)
		if err != nil {
			_ = p.Close()
			return nil, err
		}
	}
	var connectedOnce, failedOnce sync.Once
	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		p.updateConnectionCount()
		switch state {
		case webrtc.PeerConnectionStateConnected:
			connectedOnce.Do(func() { close(p.connected) })
		case webrtc.PeerConnectionStateFailed:
			failedOnce.Do(func() { close(p.failed) })
		}
	})
	return p, nil
}

func (p *Peer) addTrack(codec webrtc.RTPCodecCapability, id, mid string) (*webrtc.TrackLocalStaticSample, error) {
	track, err := webrtc.NewTrackLocalStaticSample(codec, id, "zerohome")
	if err != nil {
		return nil, err
	}
	transceiver, err := p.pc.AddTransceiverFromTrack(track, webrtc.RTPTransceiverInit{
		Direction: webrtc.RTPTransceiverDirectionSendonly,
	})
	if err != nil {
		return nil, err
	}
	if err := transceiver.SetMid(mid); err != nil {
		return nil, err
	}
	sender := transceiver.Sender()
	p.rtcp.Add(1)
	go func() {
		defer p.rtcp.Done()
		// Reading lets Pion's RTCP interceptors process feedback.
		var buf [1500]byte
		for {
			if _, _, err := sender.Read(buf[:]); err != nil {
				return
			}
		}
	}()
	return track, nil
}

// CreateOffer starts the single supported negotiation and returns an offer
// after local ICE gathering. A cancellation after SetLocalDescription still
// consumes the negotiation; close the peer rather than trying another offer.
func (p *Peer) CreateOffer(ctx context.Context) (webrtcsignal.Message, error) {
	p.signalMu.Lock()
	defer p.signalMu.Unlock()

	if p.isClosed() {
		return webrtcsignal.Message{}, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return webrtcsignal.Message{}, err
	}
	if p.pc.LocalDescription() != nil {
		return webrtcsignal.Message{}, ErrSignalingState
	}
	offer, err := p.pc.CreateOffer(nil)
	if err != nil {
		return webrtcsignal.Message{}, err
	}
	gathered := webrtc.GatheringCompletePromise(p.pc)
	if err := p.pc.SetLocalDescription(offer); err != nil {
		return webrtcsignal.Message{}, err
	}
	select {
	case <-ctx.Done():
		return webrtcsignal.Message{}, ctx.Err()
	case <-p.closed:
		return webrtcsignal.Message{}, ErrClosed
	case <-gathered:
	}
	if p.isClosed() {
		return webrtcsignal.Message{}, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return webrtcsignal.Message{}, err
	}
	local := p.pc.LocalDescription()
	if local == nil {
		return webrtcsignal.Message{}, ErrSignalingState
	}
	msg := webrtcsignal.Message{Type: webrtcsignal.Offer, SDP: webrtcsdp.Sanitize(local.SDP,
		webrtcsdp.Options{HidePrivate: p.options.HidePrivateAddresses})}
	if _, err := webrtcsignal.Encode(msg); err != nil {
		return webrtcsignal.Message{}, err
	}
	p.offered = true
	return msg, nil
}

// HandleSignal applies a client answer or ICE candidate. Following the pinned
// Python model, candidates received before the answer are queued in arrival
// order (up to 64), and a nil candidate is an end-of-candidates marker.
// This sender does not support renegotiation or ICE restarts.
func (p *Peer) HandleSignal(msg webrtcsignal.Message) error {
	p.signalMu.Lock()
	defer p.signalMu.Unlock()
	if p.isClosed() {
		return ErrClosed
	}
	if _, err := webrtcsignal.Encode(msg); err != nil {
		return err
	}
	switch msg.Type {
	case webrtcsignal.Answer:
		if !p.offered || p.answered {
			return ErrSignalingState
		}
		answer := webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: msg.SDP}
		parsed, err := answer.Unmarshal()
		if err != nil {
			return fmt.Errorf("parse WebRTC answer: %w", err)
		}
		kinds, mids := []string{"video"}, []string{videoMID}
		if p.options.EnableAudio {
			kinds, mids = append(kinds, "audio"), append(mids, audioMID)
		}
		if len(parsed.MediaDescriptions) != len(kinds) {
			return fmt.Errorf("%w: expected media sections %v in order", ErrSignalingState, kinds)
		}
		for i, m := range parsed.MediaDescriptions {
			mid, _ := m.Attribute("mid")
			_, recvOnly := m.Attribute("recvonly")
			if m.MediaName.Media != kinds[i] || m.MediaName.Port.Value == 0 || mid != mids[i] || !recvOnly {
				return fmt.Errorf("%w: answer must accept receive-only %s at MID %s", ErrSignalingState, kinds[i], mids[i])
			}
		}
		if err := p.pc.SetRemoteDescription(answer); err != nil {
			return fmt.Errorf("apply WebRTC answer: %w", err)
		}
		p.answered = true
		pending := p.pending
		p.pending = nil
		for _, c := range pending {
			if err := p.pc.AddICECandidate(c); err != nil {
				return fmt.Errorf("apply queued ICE candidate: %w", err)
			}
		}
		return nil
	case webrtcsignal.ICECandidate:
		c, err := localCandidate(msg.Candidate, p.options.EnableAudio)
		if err != nil {
			return err
		}
		if p.answered {
			return p.pc.AddICECandidate(c)
		}
		if len(p.pending) == maxPendingCandidates {
			return fmt.Errorf("%w: too many ICE candidates before answer", webrtcsignal.ErrLimitExceeded)
		}
		p.pending = append(p.pending, c)
		return nil
	default:
		return fmt.Errorf("%w: expected answer or ICE candidate", webrtcsignal.ErrInvalidMessage)
	}
}

func localCandidate(c *webrtcsignal.Candidate, enableAudio bool) (webrtc.ICECandidateInit, error) {
	if c == nil {
		return webrtc.ICECandidateInit{}, nil
	}
	matches := func(mid string, index uint64) bool {
		return (c.SDPMid == nil || *c.SDPMid == mid) && (c.SDPMLineIndex == nil || *c.SDPMLineIndex == index)
	}
	if !matches(videoMID, 0) && !(enableAudio && matches(audioMID, 1)) {
		return webrtc.ICECandidateInit{}, fmt.Errorf("%w: ICE candidate must target an offered media section", webrtcsignal.ErrInvalidMessage)
	}
	candidate, err := ice.UnmarshalCandidate(c.Line)
	// Pion emits both RTP (1) and RTCP (2) candidate lines in SDP.
	const rtcpComponent = 2
	if err != nil || candidate.NetworkType() != ice.NetworkTypeUDP4 || candidate.Type() != ice.CandidateTypeHost ||
		(candidate.Component() != ice.ComponentRTP && candidate.Component() != rtcpComponent) ||
		candidate.Port() < 1 || candidate.Port() > 65535 ||
		!loopbackIPv4(net.ParseIP(candidate.Address())) {
		return webrtc.ICECandidateInit{}, fmt.Errorf("%w: expected IPv4 UDP loopback host ICE candidate", webrtcsignal.ErrInvalidMessage)
	}
	// Pion gets the generation from the candidate line's ufrag extension.
	if c.UsernameFragment != nil && *c.UsernameFragment != "" {
		if len(*c.UsernameFragment) > 256 || strings.ContainsAny(*c.UsernameFragment, " \t\r\n\x00") {
			return webrtc.ICECandidateInit{}, fmt.Errorf("%w: invalid ICE username fragment", webrtcsignal.ErrInvalidMessage)
		}
		if ufrag, ok := candidate.GetExtension("ufrag"); ok && ufrag.Value != *c.UsernameFragment {
			return webrtc.ICECandidateInit{}, fmt.Errorf("%w: conflicting ICE username fragments", webrtcsignal.ErrInvalidMessage)
		}
		if err := candidate.AddExtension(ice.CandidateExtension{Key: "ufrag", Value: *c.UsernameFragment}); err != nil {
			return webrtc.ICECandidateInit{}, fmt.Errorf("%w: invalid ICE username fragment", webrtcsignal.ErrInvalidMessage)
		}
	}
	return webrtc.ICECandidateInit{Candidate: "candidate:" + candidate.Marshal()}, nil
}

// BindConnectionCounter attaches a process-local gauge before signaling.
// The peer owns its contribution until disconnect or Close.
func (p *Peer) BindConnectionCounter(counter *atomic.Int64) {
	p.counterMu.Lock()
	defer p.counterMu.Unlock()
	if p.counter == nil && !p.isClosed() {
		p.counter = counter
		p.syncConnectionCount()
	}
}

func (p *Peer) updateConnectionCount() {
	p.counterMu.Lock()
	defer p.counterMu.Unlock()
	p.syncConnectionCount()
}

// Pion callbacks can arrive out of order. Under counterMu, reconcile against
// current state rather than applying deltas for individual notifications.
func (p *Peer) syncConnectionCount() {
	if p.counter == nil {
		return
	}
	active := !p.isClosed() && p.pc.ConnectionState() == webrtc.PeerConnectionStateConnected
	if active == p.counted {
		return
	}
	if active {
		p.counter.Add(1)
	} else {
		p.counter.Add(-1)
	}
	p.counted = active
}

// WaitConnected waits for the first successful connection, a terminal failure,
// closure, or context cancellation. It does not wait for reconnection.
func (p *Peer) WaitConnected(ctx context.Context) error {
	if p.isClosed() {
		return ErrClosed
	}
	select {
	case <-p.closed:
		return ErrClosed
	case <-p.connected:
		return nil
	case <-p.failed:
		return ErrNotConnected
	case <-ctx.Done():
		return ctx.Err()
	}
}

// WriteVideoFrame packetizes one complete, already encoded VP8 frame. Duration
// advances the 90 kHz RTP timestamp for the next frame; it does not pace writes.
// The caller supplies frames in order and may reuse data when the call returns.
// This checks size and duration, not whether the bitstream is decodable.
func (p *Peer) WriteVideoFrame(data []byte, duration time.Duration) error {
	return p.writeVideo(data, duration, 0)
}

// ValidVideo checks the encoded sample bounds, not VP8 decodability.
func ValidVideo(data []byte, duration time.Duration) bool {
	return len(data) > 0 && len(data) <= MaxVideoFrameBytes && duration >= (time.Second+videoClockRate-1)/videoClockRate && duration <= time.Minute
}

func (p *Peer) writeVideo(data []byte, duration, gap time.Duration) error {
	p.writeMu.Lock()
	var onFirstFrame func()
	defer func() {
		p.writeMu.Unlock()
		if onFirstFrame != nil {
			onFirstFrame()
		}
	}()
	if p.isClosed() {
		return ErrClosed
	}
	if !ValidVideo(data, duration) {
		return ErrInvalidFrame
	}
	if (p.options.CanWrite != nil && !p.options.CanWrite()) || p.pc.ConnectionState() != webrtc.PeerConnectionStateConnected {
		return ErrNotConnected
	}
	if err := writeSample(p.video, data, duration, gap); err != nil {
		return err
	}
	onFirstFrame, p.options.OnFirstVideoFrame = p.options.OnFirstVideoFrame, nil
	return nil
}

// WriteAudioFrame sends one complete, already encoded 20 ms mono Opus packet.
// Each packet advances the audio RTP timestamp by 960 ticks at 48 kHz. The
// caller supplies packets in order and handles pacing, A/V sync and any
// silence insertion. Data may be reused after the call returns. Only packet
// size is checked, not the encoding, channels or duration of the bitstream.
func (p *Peer) WriteAudioFrame(data []byte) error {
	return p.writeAudio(data, 0)
}

func (p *Peer) writeAudio(data []byte, gap time.Duration) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	if p.isClosed() {
		return ErrClosed
	}
	if p.audio == nil {
		return ErrAudioDisabled
	}
	if len(data) == 0 || len(data) > MaxAudioFrameBytes {
		return ErrInvalidAudioFrame
	}
	if (p.options.CanWrite != nil && !p.options.CanWrite()) || p.pc.ConnectionState() != webrtc.PeerConnectionStateConnected {
		return ErrNotConnected
	}
	return writeSample(p.audio, data, AudioFrameDuration, gap)
}

func writeSample(track *webrtc.TrackLocalStaticSample, data []byte, duration, gap time.Duration) error {
	// Pion packetizes an empty sample as SkipSamples: advance RTP time
	// without emitting packets or manufacturing sequence number loss.
	for gap > 0 {
		step := min(gap, time.Hour) // fit uint32 ticks at both clock rates
		if err := track.WriteSample(media.Sample{Duration: step}); err != nil {
			return err
		}
		gap -= step
	}
	return track.WriteSample(media.Sample{Data: data, Duration: duration})
}

func (p *Peer) isClosed() bool {
	select {
	case <-p.closed:
		return true
	default:
		return false
	}
}

// Close stops the peer and waits for all RTCP drains. It is idempotent.
func (p *Peer) Close() error {
	p.closeOnce.Do(func() {
		close(p.closed)
		p.updateConnectionCount()
		p.signalMu.Lock()
		defer p.signalMu.Unlock()
		p.writeMu.Lock()
		defer p.writeMu.Unlock()
		p.pending = nil
		p.closeError = p.pc.GracefulClose()
		p.rtcp.Wait()
	})
	return p.closeError
}
