//go:build linux && webrtc_fixture

package httpapi

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/webrtcpeer"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// Run through scripts/staging/browser/audio-decode.sh, not the regular Go suite.
func TestStagingBrowserWebRTCAudioDecode(t *testing.T) {
	driver := os.Getenv("ZEROHOME_BROWSER_AUDIO_DECODE_DRIVER")
	if driver == "" {
		t.Skip("requires the isolated browser audio-decode runner")
	}
	interfaces, err := net.Interfaces()
	if err != nil || len(interfaces) != 1 || interfaces[0].Flags&(net.FlagLoopback|net.FlagUp) != net.FlagLoopback|net.FlagUp {
		t.Fatalf("expected only an active loopback interface; found %v (error: %v)", interfaces, err)
	}

	// Reuse the synthetic 16x16 VP8 frames and IVF fixture reader from the
	// video playback smoke. Send a key frame every five frames (10 fps).
	key := decodeAudioEvidenceHex(t, "1002009d012a100010000047088585888584880202000c0d6000feffab5080")
	delta := decodeAudioEvidenceHex(t, "b101000510ac00180018582ff400080000")
	timestamps := make([]uint64, 40)
	for i := range timestamps {
		timestamps[i] = uint64(i)
	}
	fixture := makeWebRTCFixtureIVF(10, 1, timestamps, key, delta, delta, delta, delta)
	source, err := newWebRTCFixtureSource(webRTCFixtureTestCamera, fixture, func(_ context.Context, _ int64, access WebRTCAccess) error {
		if access.Principal != webRTCTestPrincipal || access.Share != (ShareToken{}) {
			return errors.New("fixture policy denied")
		}
		return nil
	}, 20*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	// One raw 20 ms mono, 48 kHz Opus packet from a synthetic 1 kHz sine,
	// repeated at 50 packets/sec. Generated offline using FFmpeg lavfi sine
	// and libopus (-application lowdelay -frame_duration 20 -b:a 24k -vbr off).
	// No encoder, microphone, or other media input is used at test runtime.
	tone := decodeAudioEvidenceHex(t, "f8a91478b0450b643d27e0bb907a0c22b41ad5ab6aabc773b875a88b2cf8ecf26f4a2bce3a5e09fdd5e9fdfd9d418b6e959882b36a5df9112ae2edf1")
	av := audioDecodeFixtureSource{webRTCFixtureSource: source, tone: tone}
	srv := &server{now: time.Now, sessions: iceSessionRepo{checkSession: func(_ context.Context, raw, _ string, _ time.Time) (store.Principal, error) {
		if raw != webRTCTestToken {
			return store.Principal{}, store.ErrTokenInvalid
		}
		return webRTCTestPrincipal, nil
	}}}
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/" {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = io.WriteString(w, `<!doctype html><title>Synthetic WebRTC audio decode fixture</title><video playsinline></video>`)
			return
		}
		if !srv.serveWebRTCWS(w, r, av) {
			http.NotFound(w, r)
		}
	}))
	defer h.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	endpoint := fmt.Sprintf("/v1/cams/%d/webrtc?token=%s", webRTCFixtureTestCamera, webRTCTestToken)
	cmd := exec.CommandContext(ctx, "node", driver, os.Getenv("ZEROHOME_BROWSER_AUDIO_DECODE_PLAYWRIGHT"), os.Getenv("ZEROHOME_BROWSER_AUDIO_DECODE_CHROMIUM"), h.URL, endpoint)
	home := t.TempDir()
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + home, "TMPDIR=" + home, "XDG_RUNTIME_DIR=" + home}
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	cmd.WaitDelay = 3 * time.Second
	output, err := cmd.CombinedOutput()
	if ctx.Err() != nil || err != nil {
		t.Fatalf("Chromium audio/video decode: %v (context: %v)\n%s", err, ctx.Err(), output)
	}
	t.Logf("%s", output)
}

func decodeAudioEvidenceHex(t *testing.T, data string) []byte {
	t.Helper()
	b, err := hex.DecodeString(data)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

type audioDecodeFixtureSource struct {
	*webRTCFixtureSource
	tone []byte
}

func (s audioDecodeFixtureSource) Open(ctx context.Context, cameraID int64, onFirstVideoFrame func()) (WebRTCPeer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cameraID != s.cameraID {
		return nil, errWebRTCFixtureUnavailable
	}
	peer, err := webrtcpeer.New(webrtcpeer.Options{EnableAudio: true, OnFirstVideoFrame: onFirstVideoFrame})
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		_ = peer.Close()
		return nil, err
	}
	// The WebSocket's startup context ends when it sends the offer.
	playback, cancel := context.WithTimeout(context.Background(), s.lifetime)
	p := &audioDecodeFixturePeer{Peer: peer, cancel: cancel, done: make(chan struct{})}
	go p.run(playback, s.frames, s.tone)
	return p, nil
}

type audioDecodeFixturePeer struct {
	*webrtcpeer.Peer
	cancel context.CancelFunc
	done   chan struct{}
}

func (p *audioDecodeFixturePeer) Close() error {
	p.cancel()
	<-p.done
	return p.Peer.Close()
}

func (p *audioDecodeFixturePeer) run(ctx context.Context, frames []webRTCFixtureFrame, tone []byte) {
	defer close(p.done)
	defer p.Peer.Close()
	defer p.cancel()
	if err := p.WaitConnected(ctx); err != nil {
		return
	}
	start := time.Now()
	// A common clock paces 20 ms audio packets and 100 ms video frames.
	const packetsPerVideoFrame = int(100 * time.Millisecond / webrtcpeer.AudioFrameDuration)
	for i := range len(frames) * packetsPerVideoFrame {
		timer := time.NewTimer(time.Until(start.Add(time.Duration(i) * webrtcpeer.AudioFrameDuration)))
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return
		}
		if ctx.Err() != nil || p.WriteAudioFrame(tone) != nil {
			return
		}
		if i%packetsPerVideoFrame == 0 {
			frame := frames[i/packetsPerVideoFrame]
			if p.WriteVideoFrame(frame.data, frame.duration) != nil {
				return
			}
		}
	}
}
