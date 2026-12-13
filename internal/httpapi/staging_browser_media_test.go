//go:build linux && webrtc_fixture

package httpapi

import (
	"context"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

// Run through scripts/staging/browser/media.sh, not the regular Go suite.
func TestStagingBrowserWebRTCPlayback(t *testing.T) {
	driver := os.Getenv("ZEROHOME_BROWSER_MEDIA_DRIVER")
	if driver == "" {
		t.Skip("requires the isolated browser media runner")
	}
	interfaces, err := net.Interfaces()
	if err != nil || len(interfaces) != 1 || interfaces[0].Flags&(net.FlagLoopback|net.FlagUp) != net.FlagLoopback|net.FlagUp {
		t.Fatalf("expected only an active loopback interface; found %v (error: %v)", interfaces, err)
	}

	// Same synthetic 16x16 VP8 frames as TestWebRTCFixtureLoopback. Pace
	// them across several seconds so Chromium can present successive frames.
	key, err := hex.DecodeString("1002009d012a100010000047088585888584880202000c0d6000feffab5080")
	if err != nil {
		t.Fatal(err)
	}
	delta, err := hex.DecodeString("b101000510ac00180018582ff400080000")
	if err != nil {
		t.Fatal(err)
	}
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
	srv := &server{now: time.Now, sessions: iceSessionRepo{checkSession: func(_ context.Context, raw, _ string, _ time.Time) (store.Principal, error) {
		if raw != webRTCTestToken {
			return store.Principal{}, store.ErrTokenInvalid
		}
		return webRTCTestPrincipal, nil
	}}}
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/" {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = io.WriteString(w, `<!doctype html><title>WebRTC fixture</title><video muted playsinline></video>`)
			return
		}
		if !srv.serveWebRTCWS(w, r, source) {
			http.NotFound(w, r)
		}
	}))
	defer h.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "node", driver, os.Getenv("ZEROHOME_BROWSER_MEDIA_PLAYWRIGHT"), os.Getenv("ZEROHOME_BROWSER_MEDIA_CHROMIUM"), h.URL, "/v1/cams/42/webrtc?token="+webRTCTestToken)
	home := t.TempDir()
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + home, "TMPDIR=" + home, "XDG_RUNTIME_DIR=" + home}
	// Give Playwright a chance to close Chromium if the outer deadline fires.
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	cmd.WaitDelay = 3 * time.Second
	output, err := cmd.CombinedOutput()
	if ctx.Err() != nil || err != nil {
		t.Fatalf("Chromium playback: %v (context: %v)\n%s", err, ctx.Err(), output)
	}
	t.Logf("%s", output)
}
