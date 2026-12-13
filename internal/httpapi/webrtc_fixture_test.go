//go:build webrtc_fixture

package httpapi

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pion/ice/v4"
	"github.com/pion/rtp/codecs"
	"github.com/pion/webrtc/v4"
	"github.com/zerolink-m/zerohome-go/internal/media/ivf"
	"github.com/zerolink-m/zerohome-go/internal/media/webrtcpeer"
	"github.com/zerolink-m/zerohome-go/internal/media/webrtcsignal"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const webRTCFixtureTestCamera = 42

func makeWebRTCFixtureIVF(den, num uint32, timestamps []uint64, payloads ...[]byte) []byte {
	data := make([]byte, 32)
	copy(data, "DKIF\x00\x00\x20\x00VP80\x10\x00\x10\x00")
	binary.LittleEndian.PutUint32(data[16:], den)
	binary.LittleEndian.PutUint32(data[20:], num)
	binary.LittleEndian.PutUint32(data[24:], math.MaxUint32) // Advisory count from a pipe.
	for i, timestamp := range timestamps {
		payload := payloads[i%len(payloads)]
		data = binary.LittleEndian.AppendUint32(data, uint32(len(payload)))
		data = binary.LittleEndian.AppendUint64(data, timestamp)
		data = append(data, payload...)
	}
	return data
}

func allowWebRTCFixture(context.Context, int64, WebRTCAccess) error { return nil }

func TestWebRTCFixtureValidation(t *testing.T) {
	valid := makeWebRTCFixtureIVF(25, 1, []uint64{5, 6}, []byte{1})
	for _, tc := range []struct {
		name string
		data []byte
		want error
	}{
		{"empty", nil, io.ErrUnexpectedEOF},
		{"bad container", make([]byte, 32), ivf.ErrInvalidHeader},
		{"header only", valid[:32], io.ErrUnexpectedEOF},
		{"truncated frame header", valid[:33], io.ErrUnexpectedEOF},
		{"truncated payload", valid[:len(valid)-1], io.ErrUnexpectedEOF},
		{"empty frame", makeWebRTCFixtureIVF(25, 1, []uint64{0}, nil), ivf.ErrInvalidSize},
		{"byte cap", make([]byte, webRTCFixtureMaxBytes+1), nil},
		{"frame count cap", tooManyWebRTCFixtureFrames(), nil},
		{"timestamp regression", makeWebRTCFixtureIVF(25, 1, []uint64{5, 7, 6}, []byte{1}), nil},
		{"timestamp before first", makeWebRTCFixtureIVF(25, 1, []uint64{5, 4}, []byte{1}), nil},
		{"sub-tick spacing", makeWebRTCFixtureIVF(100_000, 1, []uint64{0, 1}, []byte{1}), nil},
		{"timeline cap", makeWebRTCFixtureIVF(1, 1, []uint64{0, 31}, []byte{1}), nil},
		{"timing overflow", makeWebRTCFixtureIVF(1, 1, []uint64{0, math.MaxUint64}, []byte{1}), ivf.ErrTimingOverflow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := newWebRTCFixtureSource(webRTCFixtureTestCamera, tc.data, allowWebRTCFixture, time.Second); err == nil || tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want rejection (%v)", err, tc.want)
			}
		})
	}
	for _, life := range []time.Duration{0, -time.Second, webRTCFixtureMaxLifetime + 1} {
		if _, err := newWebRTCFixtureSource(webRTCFixtureTestCamera, valid, allowWebRTCFixture, life); err == nil {
			t.Fatalf("accepted lifetime %s", life)
		}
	}
	if _, err := newWebRTCFixtureSource(0, valid, allowWebRTCFixture, time.Second); err == nil {
		t.Fatal("accepted missing camera ID")
	}
	if _, err := newWebRTCFixtureSource(webRTCFixtureTestCamera, valid, nil, time.Second); err == nil {
		t.Fatal("accepted missing authorization callback")
	}

	// Large absolute timestamps are harmless because playback starts at zero.
	data := makeWebRTCFixtureIVF(24_000, 1_001, []uint64{math.MaxUint64 - 2, math.MaxUint64 - 1, math.MaxUint64}, []byte{1})
	source, err := newWebRTCFixtureSource(webRTCFixtureTestCamera, data, allowWebRTCFixture, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	clear(data)
	if source.frames[0].Data[0] != 1 {
		t.Fatal("source did not take ownership of fixture data")
	}
	// 24000/1001 fps yields 3753 and 3754 successive ticks, not two 3753s.
	a, b, c := source.frames[0], source.frames[1], source.frames[2]
	if a.Duration != webRTCFixtureTickDuration(3753) || b.Duration != webRTCFixtureTickDuration(3754) || c.Duration != b.Duration {
		t.Fatalf("unexpected timeline: %+v", source.frames)
	}
}

func tooManyWebRTCFixtureFrames() []byte {
	timestamps := make([]uint64, webRTCFixtureMaxFrames+1)
	for i := range timestamps {
		timestamps[i] = uint64(i)
	}
	return makeWebRTCFixtureIVF(90_000, 1, timestamps, []byte{1})
}

func TestWebRTCFixtureAuthorizationAndLifetime(t *testing.T) {
	data := makeWebRTCFixtureIVF(25, 1, []uint64{0}, []byte{1})
	deny := errors.New("fixture policy denied")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	source, err := newWebRTCFixtureSource(webRTCFixtureTestCamera, data, func(_ context.Context, id int64, _ WebRTCAccess) error {
		calls++
		if id != webRTCFixtureTestCamera {
			t.Fatal("forwarded an unknown camera")
		}
		if calls == 1 {
			return deny
		}
		cancel()
		return nil
	}, 50*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if err := source.Authorize(ctx, 43, WebRTCAccess{}); !errors.Is(err, errWebRTCFixtureUnavailable) || calls != 0 {
		t.Fatalf("unknown camera: calls=%d err=%v", calls, err)
	}
	if err := source.Authorize(ctx, webRTCFixtureTestCamera, WebRTCAccess{}); !errors.Is(err, deny) {
		t.Fatalf("callback denial: %v", err)
	}
	if err := source.Authorize(ctx, webRTCFixtureTestCamera, WebRTCAccess{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation during authorization: %v", err)
	}
	if err := source.Authorize(ctx, webRTCFixtureTestCamera, WebRTCAccess{}); !errors.Is(err, context.Canceled) || calls != 2 {
		t.Fatalf("canceled authorization: calls=%d err=%v", calls, err)
	}
	if peer, err := source.Open(ctx, webRTCFixtureTestCamera, nil); peer != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled startup: peer=%v err=%v", peer, err)
	}
	if peer, err := source.Open(t.Context(), 43, nil); peer != nil || !errors.Is(err, errWebRTCFixtureUnavailable) {
		t.Fatalf("unknown camera opened: peer=%v err=%v", peer, err)
	}

	// An authorized internal Open that never negotiates must still reap itself.
	peer, err := source.Open(t.Context(), webRTCFixtureTestCamera, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	ctx, stop := context.WithTimeout(t.Context(), 2*time.Second)
	defer stop()
	waitWebRTCFixtureDone(t, ctx, peer.(*webRTCFixturePeer))
}

// Snapshot the concrete peer for lifecycle assertions without replacing its
// signaling or writing any media from the test harness itself.
type observedWebRTCFixtureSource struct {
	*webRTCFixtureSource
	opened      chan *webRTCFixturePeer
	firstFrames int
}

func (s *observedWebRTCFixtureSource) Open(ctx context.Context, id int64, onFirstVideoFrame func()) (WebRTCPeer, error) {
	p, err := s.webRTCFixtureSource.Open(ctx, id, func() {
		s.firstFrames++
		if onFirstVideoFrame != nil {
			onFirstVideoFrame()
		}
	})
	if err == nil {
		s.opened <- p.(*webRTCFixturePeer)
	}
	return p, err
}

func webRTCFixtureTone(t *testing.T) []byte {
	t.Helper()
	// One raw 20 ms mono, 48 kHz Opus packet from a synthetic 1 kHz sine,
	// repeated at 50 packets/sec. Generated offline using FFmpeg lavfi sine
	// and libopus (-application lowdelay -frame_duration 20 -b:a 24k -vbr off).
	// No encoder, microphone, or other media input is used at test runtime.
	tone, err := hex.DecodeString("f8a91478b0450b643d27e0bb907a0c22b41ad5ab6aabc773b875a88b2cf8ecf26f4a2bce3a5e09fdd5e9fdfd9d418b6e959882b36a5df9112ae2edf1")
	if err != nil {
		t.Fatal(err)
	}
	return tone
}

func TestWebRTCFixtureLoopback(t *testing.T) {
	// Pre-encoded 16x16 synthetic black VP8 keyframe and delta frame; tests
	// do not need a capture device, decoder or FFmpeg installed.
	key, err := hex.DecodeString("1002009d012a100010000047088585888584880202000c0d6000feffab5080")
	if err != nil {
		t.Fatal(err)
	}
	delta, err := hex.DecodeString("b101000510ac00180018582ff400080000")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name       string
		timestamps []uint64
		disconnect bool
		audio      bool
	}{
		{"play to EOF", []uint64{5, 23, 59}, false, false},
		{"audio to EOF", []uint64{5, 23, 59}, false, true},
		{"disconnect during playback", []uint64{5, 10_005, 10_006, 10_007, 10_008, 10_009}, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			deadline, _ := ctx.Deadline()
			fixture := makeWebRTCFixtureIVF(1000, 1, tc.timestamps, key, delta, delta)
			var packets [][]byte
			if tc.audio {
				packets = make([][]byte, 30)
				packets[0] = webRTCFixtureTone(t) // Remaining slots exercise silence fallback.
			}
			source, err := newWebRTCFixtureSource(webRTCFixtureTestCamera, fixture, func(_ context.Context, _ int64, access WebRTCAccess) error {
				if access.Principal != webRTCTestPrincipal || access.Share != (ShareToken{}) {
					return errors.New("fixture policy denied")
				}
				return nil
			}, 15*time.Second, packets...)
			if err != nil {
				t.Fatal(err)
			}
			observed := &observedWebRTCFixtureSource{webRTCFixtureSource: source, opened: make(chan *webRTCFixturePeer, 2)}
			srv := &server{now: time.Now, sessions: iceSessionRepo{checkSession: func(_ context.Context, raw, _ string, _ time.Time) (store.Principal, error) {
				switch raw {
				case webRTCTestToken:
					return webRTCTestPrincipal, nil
				case strings.ToLower(webRTCTestToken):
					return store.Principal{UserID: 99, SessionID: 98}, nil
				default:
					return store.Principal{}, store.ErrTokenInvalid
				}
			}}}
			h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !srv.serveWebRTCWS(w, r, observed) {
					http.NotFound(w, r)
				}
			}))
			defer h.Close()
			endpoint := "ws" + strings.TrimPrefix(h.URL, "http") + "/v1/cams/42/webrtc?token="
			headers := http.Header{"Origin": {h.URL}}
			denied, res, err := websocket.DefaultDialer.DialContext(ctx, endpoint+strings.ToLower(webRTCTestToken), headers)
			if denied != nil {
				denied.Close()
			}
			if res != nil {
				defer res.Body.Close()
			}
			if err == nil || res == nil || res.StatusCode != http.StatusForbidden || len(observed.opened) != 0 {
				t.Fatalf("fixture callback did not deny before opening: %v", err)
			}

			conn, _, err := websocket.DefaultDialer.DialContext(ctx, endpoint+webRTCTestToken, headers)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			_ = conn.SetReadDeadline(deadline)
			_ = conn.SetWriteDeadline(deadline)
			offer := readWebRTCTestSignal(t, conn)
			if offer.Type != webrtcsignal.Offer {
				t.Fatalf("expected an offer, got %v", offer.Type)
			}
			// The offer is written after Open, so this receive cannot block.
			peer := <-observed.opened
			if strings.Contains(offer.SDP, "m=audio ") != tc.audio {
				t.Fatal("unexpected audio negotiation")
			}
			tracks := answerWebRTCFixture(t, ctx, conn, offer.SDP, tc.audio)
			if tc.audio {
				audio := tracks[webrtc.RTPCodecTypeAudio]
				_ = audio.SetReadDeadline(deadline)
				var first uint32
				for i, want := range [][]byte{packets[0], {0xf8, 0xff, 0xfe}} {
					pkt, _, err := audio.ReadRTP()
					if err != nil {
						t.Fatal(err)
					}
					if i == 0 {
						first = pkt.Timestamp
					}
					if pkt.Timestamp-first != uint32(i*960) || !bytes.Equal(pkt.Payload, want) {
						t.Fatalf("unexpected Opus packet %v", pkt)
					}
				}
			}
			track := tracks[webrtc.RTPCodecTypeVideo]
			_ = track.SetReadDeadline(deadline)
			var ts uint32
			for i, want := range [][]byte{key, delta, delta} {
				pkt, _, err := track.ReadRTP()
				if err != nil {
					t.Fatal(err)
				}
				var vp8 codecs.VP8Packet
				got, err := vp8.Unmarshal(pkt.Payload)
				if err != nil || !bytes.Equal(got, want) || !pkt.Marker {
					t.Fatalf("frame %d: unexpected VP8 packet %x, err=%v", i, got, err)
				}
				if i == 0 {
					ts = pkt.Timestamp
					if tc.disconnect {
						_ = conn.Close()
						break
					}
				}
				if wantTicks := [...]uint32{0, 1620, 4860}[i]; pkt.Timestamp-ts != wantTicks {
					t.Fatalf("frame %d: RTP offset %d, want %d", i, pkt.Timestamp-ts, wantTicks)
				}
			}
			waitWebRTCFixtureDone(t, ctx, peer)
			if observed.firstFrames != 1 {
				t.Fatalf("first frame calls: %d", observed.firstFrames)
			}
		})
	}
}

func answerWebRTCFixture(t *testing.T, ctx context.Context, conn *websocket.Conn, offer string, audio bool) map[webrtc.RTPCodecType]*webrtc.TrackRemote {
	t.Helper()
	var settings webrtc.SettingEngine
	loopback := func(ip net.IP) bool { return ip.To4() != nil && ip.IsLoopback() }
	settings.SetNetworkTypes([]webrtc.NetworkType{webrtc.NetworkTypeUDP4})
	settings.SetIncludeLoopbackCandidate(true)
	settings.SetIPFilter(loopback)
	settings.SetRemoteIPFilter(loopback)
	settings.SetICEMulticastDNSMode(ice.MulticastDNSModeDisabled)
	var media webrtc.MediaEngine
	if err := media.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000}, PayloadType: 96,
	}, webrtc.RTPCodecTypeVideo); err != nil {
		t.Fatal(err)
	}
	count := 1
	if audio {
		count++
		if err := media.RegisterCodec(webrtc.RTPCodecParameters{
			RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2, SDPFmtpLine: "stereo=0;sprop-stereo=0"}, PayloadType: 111,
		}, webrtc.RTPCodecTypeAudio); err != nil {
			t.Fatal(err)
		}
	}
	receiver, err := webrtc.NewAPI(webrtc.WithSettingEngine(settings), webrtc.WithMediaEngine(&media)).NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = receiver.GracefulClose() })
	tracks := make(chan *webrtc.TrackRemote, count)
	receiver.OnTrack(func(track *webrtc.TrackRemote, _ *webrtc.RTPReceiver) { tracks <- track })
	if err := receiver.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: offer}); err != nil {
		t.Fatal(err)
	}
	answer, err := receiver.CreateAnswer(nil)
	if err != nil {
		t.Fatal(err)
	}
	gather := webrtc.GatheringCompletePromise(receiver)
	if err := receiver.SetLocalDescription(answer); err != nil {
		t.Fatal(err)
	}
	select {
	case <-gather:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	writeWebRTCTestSignal(t, conn, webrtcsignal.Message{Type: webrtcsignal.Answer, SDP: receiver.LocalDescription().SDP})
	remote := make(map[webrtc.RTPCodecType]*webrtc.TrackRemote)
	for len(remote) < count {
		select {
		case track := <-tracks:
			remote[track.Kind()] = track
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	return remote
}

func waitWebRTCFixtureDone(t *testing.T, ctx context.Context, peer *webRTCFixturePeer) {
	t.Helper()
	select {
	case <-peer.done:
	case <-ctx.Done():
		t.Fatal("fixture did not reap peer")
	}
	if _, err := peer.CreateOffer(ctx); !errors.Is(err, webrtcpeer.ErrClosed) {
		t.Fatalf("expected underlying peer to be closed, got %v", err)
	}
	for range 2 {
		if err := peer.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
