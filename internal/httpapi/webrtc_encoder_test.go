//go:build linux && webrtc_fixture

package httpapi

import (
	"bytes"
	"context"
	"errors"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pion/rtp/codecs"
	"github.com/pion/webrtc/v4"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/vp8encoder"
)

func TestWebRTCLiveWorker(t *testing.T) {
	for _, cause := range []string{"lease", "generation", "cancel", "overflow"} {
		t.Run(cause, func(t *testing.T) {
			cfg, repo, lose := liveTestConfig(t)
			cfg.Producer.Hub = ingest.New(0, 8)
			cfg.Producer.Generation = cfg.Producer.Hub.Reset(nil)
			_, in, err := NewWithLiveWebRTC("", repo, AuthConfig{}, MediaConfig{}, cfg)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			err = in.RunVP8(ctx, func(run context.Context, sub *ingest.Subscription, write func([]byte, time.Duration) error) error {
				if err := in.RunVP8(ctx, vp8encoder.Run); !errors.Is(err, errLiveUnavailable) {
					t.Fatal("duplicate worker")
				}
				switch cause {
				case "lease":
					lose()
				case "generation":
					cfg.Producer.Hub.Reset(nil)
				case "cancel":
					cancel()
				case "overflow":
					if err := cfg.Producer.Hub.FeedRemote(cfg.Producer.Generation, make([]byte, 9), nil); err != nil {
						t.Fatal(err)
					}
					return vp8encoder.Run(run, sub, write)
				}
				<-run.Done()
				if write([]byte{2}, time.Second) == nil {
					t.Fatal("stale output accepted")
				}
				return run.Err()
			})
			want := context.Canceled
			if cause == "overflow" {
				want = ingest.ErrOverflow
			}
			if !errors.Is(err, want) || cfg.Producer.Hub.Viewers() != 0 || in.source.valid() {
				t.Fatalf("worker not fenced: %v", err)
			}
		})
	}
}

func TestWebRTCLiveFFmpegLoopback(t *testing.T) {
	if os.Getenv("ZEROHOME_TEST_FFMPEG") != "1" {
		t.Skip("requires FFmpeg with libx264 and libvpx")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "/usr/bin/ffmpeg", "-nostdin", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc2=size=128x96:rate=20", "-an", "-frames:v", "80", "-threads", "1", "-c:v", "libx264", "-tune", "zerolatency", "-g", "20", "-movflags", "frag_keyframe+empty_moov+default_base_moof", "-f", "mp4", "pipe:1")
	cmd.Env = []string{}
	data, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	cfg, repo, _ := liveTestConfig(t)
	h, in, err := NewWithLiveWebRTC("", repo, AuthConfig{}, MediaConfig{}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	defer srv.Close()
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, "ws"+strings.TrimPrefix(srv.URL, "http")+"/v1/cams/42/webrtc?token="+webRTCTestToken, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	deadline, _ := ctx.Deadline()
	_ = conn.SetReadDeadline(deadline)
	offer := readWebRTCTestSignal(t, conn)
	done := make(chan error, 1)
	go func() {
		done <- in.RunVP8(ctx, func(run context.Context, sub *ingest.Subscription, write func([]byte, time.Duration) error) error {
			if err := cfg.Producer.Hub.Feed(cfg.Producer.Generation, data); err != nil {
				return err
			}
			return vp8encoder.Run(run, sub, write)
		})
	}()
	video := answerWebRTCFixture(t, ctx, conn, offer.SDP, false)[webrtc.RTPCodecTypeVideo]
	_ = video.SetReadDeadline(deadline)
	pkt, _, err := video.ReadRTP()
	if err != nil {
		t.Fatal(err)
	}
	var vp8 codecs.VP8Packet
	payload, err := vp8.Unmarshal(pkt.Payload)
	if err != nil || len(payload) < 10 || payload[0]&1 != 0 || !bytes.Equal(payload[3:6], []byte{0x9d, 1, 0x2a}) {
		t.Fatal("expected encoded keyframe")
	}
	cfg.Producer.Hub.Reset(nil)
	select {
	case err := <-done:
		if err == nil || cfg.Producer.Hub.Viewers() != 0 || in.source.valid() {
			t.Fatalf("worker survived reset: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("encoder not reaped")
	}
}
