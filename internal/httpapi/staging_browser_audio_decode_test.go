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
	tone := webRTCFixtureTone(t)
	const packetsPerFrame = int(100 * time.Millisecond / webrtcpeer.AudioFrameDuration)
	packets := make([][]byte, len(timestamps)*packetsPerFrame)
	for i := range packets {
		packets[i] = tone
	}
	source, err := newWebRTCFixtureSource(webRTCFixtureTestCamera, fixture, func(_ context.Context, _ int64, access WebRTCAccess) error {
		if access.Principal != webRTCTestPrincipal || access.Share != (ShareToken{}) {
			return errors.New("fixture policy denied")
		}
		return nil
	}, 20*time.Second, packets...)
	if err != nil {
		t.Fatal(err)
	}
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
		if !srv.serveWebRTCWS(w, r, source) {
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
