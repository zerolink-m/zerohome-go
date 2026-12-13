package webrtcpeer

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"
	"github.com/pion/webrtc/v4"
	"github.com/zerolink-m/zerohome-go/internal/media/webrtcsignal"
)

func newTestPeer(t *testing.T, opts Options) *Peer {
	t.Helper()
	p, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := p.Close(); err != nil {
			t.Error(err)
		}
	})
	return p
}

func newLoopbackReceiver(t *testing.T, enableAudio bool) *webrtc.PeerConnection {
	t.Helper()
	api, err := newLoopbackAPI(enableAudio)
	if err != nil {
		t.Fatal(err)
	}
	receiver, err := api.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := receiver.GracefulClose(); err != nil {
			t.Error(err)
		}
	})
	return receiver
}

func onWire(t *testing.T, msg webrtcsignal.Message) webrtcsignal.Message {
	t.Helper()
	data, err := webrtcsignal.Encode(msg)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := webrtcsignal.Decode(data)
	if err != nil {
		t.Fatal(err)
	}
	return decoded
}

func TestLoopbackVP8(t *testing.T) {
	t.Run("inline ICE", func(t *testing.T) { testLoopbackMedia(t, false, false) })
	t.Run("early trickle ICE", func(t *testing.T) { testLoopbackMedia(t, true, false) })
}

func TestLoopbackVP8AndOpus(t *testing.T) {
	t.Run("inline ICE", func(t *testing.T) { testLoopbackMedia(t, false, true) })
	t.Run("early trickle ICE", func(t *testing.T) { testLoopbackMedia(t, true, true) })
}

func testLoopbackMedia(t *testing.T, trickle, enableAudio bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	firstFrames := 0
	p := newTestPeer(t, Options{EnableAudio: enableAudio, OnFirstVideoFrame: func() { firstFrames++ }})
	if err := p.WriteVideoFrame([]byte{1}, 40*time.Millisecond); !errors.Is(err, ErrNotConnected) || firstFrames != 0 {
		t.Fatalf("pre-connect video write: error=%v, first-frame calls=%d", err, firstFrames)
	}
	receiver := newLoopbackReceiver(t, enableAudio)
	tracks := make(chan *webrtc.TrackRemote, 2)
	receiver.OnTrack(func(track *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		select {
		case tracks <- track:
		default:
		}
	})

	offer, err := p.CreateOffer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	offer = onWire(t, offer)
	if offer.Type != webrtcsignal.Offer {
		t.Fatalf("expected offer, got %v", offer.Type)
	}
	checkMediaSDP(t, offer.SDP, "sendonly", enableAudio)
	// Verify the advertised candidates are all loopback. In the trickle case
	// remove them so only the sender's queued candidates can start ICE.
	offerCandidates := 0
	var offerLines []string
	for _, line := range strings.Split(offer.SDP, "\r\n") {
		switch {
		case strings.HasPrefix(line, "a=candidate:"):
			offerCandidates++
			mid := "0"
			if _, err := localCandidate(&webrtcsignal.Candidate{Line: strings.TrimPrefix(line, "a="), SDPMid: &mid}, false); err != nil {
				t.Fatalf("offer candidate %q: %v", line, err)
			}
		case line == "a=end-of-candidates":
		default:
			offerLines = append(offerLines, line)
		}
	}
	if offerCandidates == 0 {
		t.Fatal("offer did not advertise loopback ICE candidates")
	}
	if trickle {
		offer.SDP = strings.Join(offerLines, "\r\n")
	}
	if err := receiver.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: offer.SDP}); err != nil {
		t.Fatal(err)
	}
	answer, err := receiver.CreateAnswer(nil)
	if err != nil {
		t.Fatal(err)
	}
	gathered := webrtc.GatheringCompletePromise(receiver)
	if err := receiver.SetLocalDescription(answer); err != nil {
		t.Fatal(err)
	}
	select {
	case <-gathered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	answerSDP := receiver.LocalDescription().SDP
	checkMediaSDP(t, answerSDP, "recvonly", enableAudio)
	if trickle {
		answerSDP = sendEarlyCandidates(t, p, answerSDP, enableAudio)
	}
	badAnswers := map[string]string{"inactive video": strings.Replace(answerSDP, "a=recvonly", "a=inactive", 1)}
	if enableAudio {
		videoSection, audioSection, _ := strings.Cut(answerSDP, "m=audio ")
		badAnswers["missing audio"] = videoSection
		badAnswers["inactive audio"] = videoSection + "m=audio " + strings.Replace(audioSection, "a=recvonly", "a=inactive", 1)
		badAnswers["rejected audio"] = videoSection + "m=audio 0" + audioSection[strings.IndexByte(audioSection, ' '):]
		badAnswers["wrong audio MID"] = strings.Replace(answerSDP, "a=mid:1\r\n", "a=mid:2\r\n", 1)
	}
	for name, sdp := range badAnswers {
		if err := p.HandleSignal(webrtcsignal.Message{Type: webrtcsignal.Answer, SDP: sdp}); !errors.Is(err, ErrSignalingState) {
			t.Fatalf("%s: %v", name, err)
		}
	}
	answerMessage := onWire(t, webrtcsignal.Message{Type: webrtcsignal.Answer, SDP: answerSDP})
	if err := p.HandleSignal(answerMessage); err != nil {
		t.Fatal(err)
	}
	if len(p.pending) != 0 {
		t.Fatal("pending candidates were not cleared")
	}
	if err := p.WaitConnected(ctx); err != nil {
		t.Fatal(err)
	}
	if err := p.HandleSignal(answerMessage); !errors.Is(err, ErrSignalingState) {
		t.Fatalf("duplicate answer: %v", err)
	}

	// A 16x16 black VP8 keyframe, encoded from a synthetic color source.
	keyframe, err := hex.DecodeString("1002009d012a100010000047088585888584880202000c0d6000feffab5080")
	if err != nil {
		t.Fatal(err)
	}
	// Opaque oversized frame data tests multi-packet transport, not decoding.
	fragmented := bytes.Repeat([]byte{0x12, 0x34, 0x56}, 850)
	const duration = 40 * time.Millisecond
	if enableAudio {
		// A synthetic 20 ms mono Opus silence packet (no encoder or input device).
		for range 2 {
			if err := p.WriteAudioFrame(opusSilence); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := p.WriteVideoFrame(nil, duration); !errors.Is(err, ErrInvalidFrame) || firstFrames != 0 {
		t.Fatalf("after negotiation, audio (if enabled) and invalid video: error=%v, first-frame calls=%d", err, firstFrames)
	}
	for _, frame := range [][]byte{keyframe, fragmented} {
		if err := p.WriteVideoFrame(frame, duration); err != nil {
			t.Fatal(err)
		}
		if firstFrames != 1 {
			t.Fatalf("after successful video write, first-frame calls=%d, want 1", firstFrames)
		}
	}
	remote := make(map[webrtc.RTPCodecType]*webrtc.TrackRemote)
	wantTracks := 1
	if enableAudio {
		wantTracks++
	}
	for range wantTracks {
		select {
		case track := <-tracks:
			remote[track.Kind()] = track
			deadline, _ := ctx.Deadline()
			if err := track.SetReadDeadline(deadline); err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	track := remote[webrtc.RTPCodecTypeVideo]
	if track == nil {
		t.Fatal("missing remote video track")
	}
	if enableAudio {
		checkOpusRTP(t, remote[webrtc.RTPCodecTypeAudio])
	}
	if codec := track.Codec(); codec.MimeType != webrtc.MimeTypeVP8 || codec.ClockRate != videoClockRate {
		t.Fatalf("unexpected codec: %+v", codec)
	}
	firstHeader, n := readFrame(t, track, keyframe)
	if n != 1 {
		t.Fatalf("small frame used %d RTP packets", n)
	}
	secondHeader, n := readFrame(t, track, fragmented)
	if n < 2 {
		t.Fatalf("large frame used %d RTP packets", n)
	}
	if secondHeader.Timestamp-firstHeader.Timestamp != 3600 || secondHeader.SequenceNumber != firstHeader.SequenceNumber+1 || secondHeader.SSRC != firstHeader.SSRC {
		t.Fatalf("unexpected RTP continuity: %+v -> %+v", firstHeader, secondHeader)
	}
	if enableAudio {
		// Confirm that Pion maps an empty gap sample to timestamp ticks,
		// not an extra RTP packet or a gap in sequence numbers.
		if err := p.writeVideo(keyframe, duration, 250*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		third, _ := readFrame(t, track, keyframe)
		if third.Timestamp-secondHeader.Timestamp != 26100 || third.SequenceNumber != secondHeader.SequenceNumber+uint16(n) {
			t.Fatalf("unexpected RTP gap: %+v -> %+v", secondHeader, third)
		}
		video := make(chan EncodedFrame, 1)
		video <- EncodedFrame{keyframe, duration}
		close(video)
		if err := p.Play(ctx, video, nil); err != nil {
			t.Fatal(err)
		}
		readFrame(t, track, keyframe)
		pkt, _, err := remote[webrtc.RTPCodecTypeAudio].ReadRTP()
		if err != nil || !bytes.Equal(pkt.Payload, opusSilence) || firstFrames != 1 {
			t.Fatalf("missing fallback silence or duplicate first frame: %v %v %d", pkt, err, firstFrames)
		}
	}
}

func checkMediaSDP(t *testing.T, raw, direction string, enableAudio bool) {
	t.Helper()
	sdp := webrtc.SessionDescription{SDP: raw}
	parsed, err := sdp.Unmarshal()
	if err != nil {
		t.Fatal(err)
	}
	want := 1
	if enableAudio {
		want = 2
	}
	if len(parsed.MediaDescriptions) != want || parsed.MediaDescriptions[0].MediaName.Media != "video" {
		t.Fatalf("expected %d media sections with video first", want)
	}
	for i, m := range parsed.MediaDescriptions {
		if _, ok := m.Attribute(direction); !ok {
			t.Fatalf("section %d was not %s", i, direction)
		}
		if mid, _ := m.Attribute("mid"); mid != []string{videoMID, audioMID}[i] {
			t.Fatalf("unexpected MID %q on section %d", mid, i)
		}
	}
	if enableAudio {
		audio := parsed.MediaDescriptions[1]
		rtpmap, _ := audio.Attribute("rtpmap")
		fmtp, _ := audio.Attribute("fmtp")
		if audio.MediaName.Media != "audio" || !strings.EqualFold(rtpmap, "111 opus/48000/2") || fmtp != "111 stereo=0;sprop-stereo=0" {
			t.Fatalf("expected mono Opus audio, got %v, %q, %q", audio.MediaName, rtpmap, fmtp)
		}
	}
}

var opusSilence = []byte{0xf8, 0xff, 0xfe}

func checkOpusRTP(t *testing.T, track *webrtc.TrackRemote) {
	t.Helper()
	if track == nil {
		t.Fatal("missing remote audio track")
	}
	if codec := track.Codec(); !strings.EqualFold(codec.MimeType, webrtc.MimeTypeOpus) || codec.ClockRate != 48000 || codec.Channels != 2 {
		t.Fatalf("unexpected Opus codec: %+v", codec)
	}
	var first rtp.Header
	for i := range 2 {
		pkt, _, err := track.ReadRTP()
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(pkt.Payload, opusSilence) || pkt.Version != 2 || pkt.PayloadType != uint8(track.PayloadType()) {
			t.Fatalf("unexpected Opus RTP packet: %+v", pkt)
		}
		if i == 0 {
			first = pkt.Header
		} else if pkt.Timestamp-first.Timestamp != 960 || pkt.SequenceNumber != first.SequenceNumber+1 || pkt.SSRC != first.SSRC {
			t.Fatalf("unexpected Opus RTP continuity: %+v -> %+v", first, pkt.Header)
		}
	}
}

// Send candidates through signaling and remove them from SDP to exercise the
// early ICE queue without duplicate inline candidates.
func sendEarlyCandidates(t *testing.T, p *Peer, answer string, enableAudio bool) string {
	t.Helper()
	var answerLines []string
	candidateCount := 0
	mid := videoMID
	index := uint64(0)
	if enableAudio {
		// BUNDLE shares one ICE transport. Exercise candidates addressed to
		// the second media section even though gathering advertises them on video.
		mid, index = audioMID, 1
	}
	for _, line := range strings.Split(answer, "\r\n") {
		switch {
		case strings.HasPrefix(line, "a=candidate:"):
			candidateCount++
			candidate := &webrtcsignal.Candidate{Line: strings.TrimPrefix(line, "a="), SDPMid: &mid, SDPMLineIndex: &index}
			if err := p.HandleSignal(onWire(t, webrtcsignal.Message{Type: webrtcsignal.ICECandidate, Candidate: candidate})); err != nil {
				t.Fatalf("candidate %q: %v", candidate.Line, err)
			}
		case line == "a=end-of-candidates":
		default:
			answerLines = append(answerLines, line)
		}
	}
	if candidateCount == 0 {
		t.Fatal("no loopback candidates gathered")
	}
	if err := p.HandleSignal(onWire(t, webrtcsignal.Message{Type: webrtcsignal.ICECandidate})); err != nil {
		t.Fatal(err)
	}
	return strings.Join(answerLines, "\r\n")
}

func readFrame(t *testing.T, track *webrtc.TrackRemote, want []byte) (rtp.Header, int) {
	t.Helper()
	var first rtp.Header
	var got []byte
	for i := 0; ; i++ {
		pkt, _, err := track.ReadRTP()
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first = pkt.Header
		}
		if pkt.Version != 2 || pkt.Timestamp != first.Timestamp || pkt.SequenceNumber != first.SequenceNumber+uint16(i) ||
			pkt.SSRC != first.SSRC || pkt.PayloadType != uint8(track.PayloadType()) || pkt.MarshalSize() > 1200 {
			t.Fatalf("invalid RTP fragment %d: %+v", i, pkt.Header)
		}
		var vp8 codecs.VP8Packet
		payload, err := vp8.Unmarshal(pkt.Payload)
		if err != nil || (vp8.S == 1) != (i == 0) {
			t.Fatalf("invalid VP8 descriptor in fragment %d: %+v (%v)", i, vp8, err)
		}
		got = append(got, payload...)
		if len(got) > len(want) || pkt.Marker != (len(got) == len(want)) {
			t.Fatal("RTP marker did not match frame boundary")
		}
		if pkt.Marker {
			if !bytes.Equal(got, want) {
				t.Fatal("reassembled frame differs from input")
			}
			return first, i + 1
		}
	}
}

func TestOfferAddressHidingAndState(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	p := newTestPeer(t, Options{HidePrivateAddresses: true})
	if err := p.HandleSignal(webrtcsignal.Message{Type: webrtcsignal.Answer, SDP: "invalid"}); !errors.Is(err, ErrSignalingState) {
		t.Fatalf("premature answer: %v", err)
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if _, err := p.CreateOffer(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("offer with canceled context: %v", err)
	}
	if err := p.WaitConnected(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("wait with canceled context: %v", err)
	}
	msg, err := p.CreateOffer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	local := p.pc.LocalDescription().SDP
	if !strings.Contains(local, "a=candidate:") || strings.Contains(msg.SDP, "a=candidate:") || strings.Contains(msg.SDP, "127.0.0.1") {
		t.Fatal("sanitization must hide loopback only in the outgoing offer")
	}
	if _, err := p.CreateOffer(ctx); !errors.Is(err, ErrSignalingState) {
		t.Fatalf("duplicate offer: %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if err := p.WaitConnected(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("wait after close: %v", err)
	}
	if _, err := p.CreateOffer(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("offer after close: %v", err)
	}
	if err := p.HandleSignal(webrtcsignal.Message{Type: webrtcsignal.ICECandidate}); !errors.Is(err, ErrClosed) {
		t.Fatalf("signaling after close: %v", err)
	}
	if err := p.WriteVideoFrame([]byte{1}, time.Second); !errors.Is(err, ErrClosed) {
		t.Fatalf("write after close: %v", err)
	}
}

func TestAudioValidation(t *testing.T) {
	p := newTestPeer(t, Options{})
	if err := p.WriteAudioFrame(opusSilence); !errors.Is(err, ErrAudioDisabled) {
		t.Fatalf("write with audio disabled: %v", err)
	}
	p = newTestPeer(t, Options{EnableAudio: true})
	for _, data := range [][]byte{nil, make([]byte, MaxAudioFrameBytes+1)} {
		if err := p.WriteAudioFrame(data); !errors.Is(err, ErrInvalidAudioFrame) {
			t.Fatalf("audio frame of %d bytes: %v", len(data), err)
		}
	}
	if err := p.WriteAudioFrame(opusSilence); !errors.Is(err, ErrNotConnected) {
		t.Fatalf("audio write before connecting: %v", err)
	}
	mid := audioMID
	index := uint64(0)
	if err := p.HandleSignal(webrtcsignal.Message{Type: webrtcsignal.ICECandidate, Candidate: &webrtcsignal.Candidate{
		Line: "candidate:1 1 udp 2130706431 127.0.0.1 5000 typ host", SDPMid: &mid, SDPMLineIndex: &index,
	}}); !errors.Is(err, webrtcsignal.ErrInvalidMessage) {
		t.Fatalf("mismatched MID/index: %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if err := p.WriteAudioFrame(opusSilence); !errors.Is(err, ErrClosed) {
		t.Fatalf("audio write after close: %v", err)
	}
}

func TestCandidateAndFrameValidation(t *testing.T) {
	p := newTestPeer(t, Options{})
	mid := "0"
	for _, value := range []string{"candidate:bad", "candidate:1 1 udp 2130706431 192.0.2.1 5000 typ host", "candidate:1 1 udp 2130706431 host.local 5000 typ host"} {
		msg := webrtcsignal.Message{Type: webrtcsignal.ICECandidate, Candidate: &webrtcsignal.Candidate{Line: value, SDPMid: &mid}}
		if err := p.HandleSignal(msg); !errors.Is(err, webrtcsignal.ErrInvalidMessage) {
			t.Fatalf("invalid candidate %q: %v", value, err)
		}
	}
	index := uint64(1)
	misdirected := webrtcsignal.Message{Type: webrtcsignal.ICECandidate, Candidate: &webrtcsignal.Candidate{
		Line: "candidate:1 1 udp 2130706431 127.0.0.1 5000 typ host", SDPMLineIndex: &index,
	}}
	if err := p.HandleSignal(misdirected); !errors.Is(err, webrtcsignal.ErrInvalidMessage) {
		t.Fatalf("misdirected candidate: %v", err)
	}
	end := webrtcsignal.Message{Type: webrtcsignal.ICECandidate}
	for i := 0; i < maxPendingCandidates; i++ {
		if err := p.HandleSignal(end); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.HandleSignal(end); !errors.Is(err, webrtcsignal.ErrLimitExceeded) {
		t.Fatalf("candidate overflow: %v", err)
	}
	for _, tc := range []struct {
		data     []byte
		duration time.Duration
	}{
		{nil, time.Second}, {[]byte{1}, time.Nanosecond}, {[]byte{1}, 0}, {[]byte{1}, time.Hour}, {make([]byte, MaxVideoFrameBytes+1), time.Second},
	} {
		if err := p.WriteVideoFrame(tc.data, tc.duration); !errors.Is(err, ErrInvalidFrame) {
			t.Fatalf("frame of %d bytes/%v: %v", len(tc.data), tc.duration, err)
		}
	}
	if err := p.WriteVideoFrame([]byte{1}, time.Second); !errors.Is(err, ErrNotConnected) {
		t.Fatalf("write before connecting: %v", err)
	}
}
