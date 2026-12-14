//go:build linux && webrtc_fixture

package httpapi

import (
	"bytes"
	"context"
	"errors"
	"image"
	"image/jpeg"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/zerolink-m/zerohome-go/internal/media/camerasnapshot"
	"github.com/zerolink-m/zerohome-go/internal/media/hls"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/vp8encoder"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

func TestCameraCapabilitiesFFmpeg(t *testing.T) {
	if os.Getenv("ZEROHOME_TEST_FFMPEG") != "1" {
		t.Skip("requires FFmpeg with libx264, libvpx, AAC and Opus, and prlimit")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	data := syntheticCameraAV(t, ctx, true, "8")
	start, loss := make(chan struct{}), make(chan struct{})
	replacement := make(chan struct{})
	run := func(ctx context.Context, hub *ingest.Hub, gen uint64) error {
		if gen == 1 {
			select {
			case <-start:
			case <-ctx.Done():
				return ctx.Err()
			}
			if err := hub.Feed(gen, data); err != nil {
				return err
			}
			select {
			case <-loss:
				return ingest.ErrProcessExit
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		close(replacement)
		<-ctx.Done()
		return ctx.Err()
	}
	m, err := StartCameraMedia(ctx, 42, run, cameraMediaRetry, hls.ProcessOptions{Binary: "/usr/bin/ffmpeg", SegmentDuration: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	repo := &snapshotRepo{}
	repo.p = store.Principal{UserID: 5, SessionID: 9}
	live := cameraCapabilitiesLive(ctx, m, repo)
	live.Audio = true
	h, in, err := NewWithCameraCapabilities("", repo, AuthConfig{}, MediaConfig{}, m, camerasnapshot.Extract, &live)
	if err != nil {
		t.Fatal(err)
	}
	conn, offer := cameraCapabilitiesOffer(t, ctx, h)
	done := make(chan error, 1)
	go func() {
		done <- in.RunAV(ctx, func(run context.Context, sub *ingest.Subscription, write func([]byte, time.Duration) error, audio func([]byte) error) error {
			// Both HLS and RunAV must be subscribed before the single feed.
			close(start)
			return vp8encoder.RunAV(run, sub, write, audio)
		})
	}()
	tracks := answerWebRTCFixture(t, ctx, conn, offer, true)
	deadline, _ := ctx.Deadline()
	checkLiveTracks(t, tracks, deadline, true, true)
	if err := m.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	get := cameraCapabilitiesGET(t, ctx, h)
	playlist := string(get(cameraMediaPlaylist))
	segmentPath := localHLSTestBase + scratchHLSSegmentName(t, playlist)
	checkCameraFrame(t, ctx, "mpegts", get(segmentPath))
	img, err := jpeg.Decode(bytes.NewReader(get(snapshotPath)))
	if err != nil || img.Bounds() != image.Rect(0, 0, 128, 96) || repo.checks != 2 {
		t.Fatalf("snapshot decode: checks=%d err=%v", repo.checks, err)
	}
	if !in.source.valid() || live.Producer.Hub.Viewers() != 2 {
		t.Fatal("expected HLS and encoder on the pinned generation")
	}

	// End the source while the HTTP stream is still subscribed, without
	// canceling the lease, the request or the encoder's parent context.
	w := &cameraStreamRecorder{ResponseRecorder: httptest.NewRecorder()}
	w.onFlush = func() {
		if w.flushes == 2 {
			close(loss)
		}
	}
	h.ServeHTTP(w, localHLSTestRequest(http.MethodGet, cameraMediaStream, localHLSTestSession).WithContext(ctx))
	if w.Code != http.StatusOK || w.flushes != 2 {
		t.Fatalf("fMP4: status=%d flushes=%d", w.Code, w.flushes)
	}
	select {
	case <-replacement:
	case <-ctx.Done():
		t.Fatal("source did not restart")
	}
	select {
	case err := <-done:
		if err == nil || in.source.valid() || live.Producer.Hub.Generation().ID == live.Producer.Generation {
			t.Fatalf("encoder survived rollover: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("encoder not reaped")
	}
	if _, _, err := conn.ReadMessage(); !websocket.IsCloseError(err, websocket.CloseAbnormalClosure, websocket.CloseNormalClosure) || ctx.Err() != nil {
		t.Fatalf("expected signaling close on rollover: %v", err)
	}
	if !errors.Is(in.WriteVP8([]byte{2}, time.Second), errLiveUnavailable) || !errors.Is(in.WriteOpus([]byte{0xf8, 0xff, 0xfe}), errLiveUnavailable) {
		t.Fatal("stale encoder not fenced")
	}
	checkCameraFrame(t, ctx, "mov", w.Body.Bytes())
	stale := httptest.NewRecorder()
	h.ServeHTTP(stale, localHLSTestRequest(http.MethodGet, segmentPath, localHLSTestSession).WithContext(ctx))
	if stale.Code != http.StatusNotFound {
		t.Fatalf("old HLS segment after rollover: %d", stale.Code)
	}
}

func checkCameraFrame(t *testing.T, ctx context.Context, format string, data []byte) {
	t.Helper()
	decode := exec.CommandContext(ctx, "/usr/bin/ffmpeg", "-nostdin", "-v", "error", "-xerror",
		"-protocol_whitelist", "pipe", "-threads", "1", "-f", format, "-i", "pipe:0",
		"-frames:v", "1", "-threads", "1", "-pix_fmt", "gray", "-f", "rawvideo", "pipe:1")
	decode.Env = []string{}
	decode.Stdin = bytes.NewReader(data)
	if frame, err := decode.Output(); err != nil || len(frame) != 128*96 {
		t.Fatalf("%s decode: %d bytes, %v", format, len(frame), err)
	}
}
