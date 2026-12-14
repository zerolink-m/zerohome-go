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
			cfg.Audio = true
			cfg.Producer.Hub = ingest.New(0, 8)
			cfg.Producer.Generation = cfg.Producer.Hub.Reset(nil)
			_, in, err := NewWithLiveWebRTC("", repo, AuthConfig{}, MediaConfig{}, cfg)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			err = in.RunAV(ctx, func(run context.Context, sub *ingest.Subscription, write func([]byte, time.Duration) error, audio func([]byte) error) error {
				if audio == nil {
					t.Fatal("missing audio callback")
				}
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
					return vp8encoder.RunAV(run, sub, write, audio)
				}
				<-run.Done()
				if write([]byte{2}, time.Second) == nil || audio([]byte{0xf8, 0xff, 0xfe}) == nil {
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
	for _, tc := range []struct {
		name         string
		enable, tone bool
	}{
		{"video", false, false}, {"silent", true, false}, {"tone", true, true}, {"disabled", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) { testLiveEncoder(t, tc.enable, tc.tone) })
	}
}

func testLiveEncoder(t *testing.T, enable, tone bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	data := syntheticCameraAV(t, ctx, tone, "4")
	cfg, repo, _ := liveTestConfig(t)
	cfg.Audio = enable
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
		done <- in.RunAV(ctx, func(run context.Context, sub *ingest.Subscription, write func([]byte, time.Duration) error, audio func([]byte) error) error {
			if err := cfg.Producer.Hub.Feed(cfg.Producer.Generation, data); err != nil {
				return err
			}
			return vp8encoder.RunAV(run, sub, write, audio)
		})
	}()
	tracks := answerWebRTCFixture(t, ctx, conn, offer.SDP, enable)
	checkLiveTracks(t, tracks, deadline, enable, tone)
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

func syntheticCameraAV(t *testing.T, ctx context.Context, tone bool, duration string) []byte {
	t.Helper()
	args := []string{"-nostdin", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc2=size=128x96:rate=20"}
	if tone {
		args = append(args, "-f", "lavfi", "-i", "sine=frequency=440:sample_rate=44100", "-c:a", "aac")
	}
	// Model live fMP4: the trailing mfra index is not a replayable GOP.
	args = append(args, "-t", duration, "-threads", "1", "-c:v", "libx264", "-tune", "zerolatency", "-g", "20", "-movflags", "frag_keyframe+empty_moov+default_base_moof+skip_trailer", "-f", "mp4", "pipe:1")
	cmd := exec.CommandContext(ctx, "/usr/bin/ffmpeg", args...)
	cmd.Env = []string{}
	data, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func checkLiveTracks(t *testing.T, tracks map[webrtc.RTPCodecType]*webrtc.TrackRemote, deadline time.Time, enable, tone bool) {
	t.Helper()
	video := tracks[webrtc.RTPCodecTypeVideo]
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
	if enable {
		a := tracks[webrtc.RTPCodecTypeAudio]
		_ = a.SetReadDeadline(deadline)
		var prev uint32
		encoded := 0
		// Peer.Play may supply silence while FFmpeg starts. Check ten
		// packets from the first tone, allowing up to one second of preroll.
		sampled := 0
		for i := 0; i < 60 && sampled < 10; i++ {
			p, _, err := a.ReadRTP()
			if err != nil {
				t.Fatal(err)
			}
			if i > 0 && p.Timestamp-prev != 960 {
				t.Fatal("wrong Opus cadence")
			}
			prev = p.Timestamp
			if !bytes.Equal(p.Payload, []byte{0xf8, 0xff, 0xfe}) {
				if !tone || len(p.Payload) != 80 || p.Payload[0]&4 != 0 {
					t.Fatal("unexpected audio payload")
				}
				encoded++
			}
			if !tone || encoded > 0 {
				sampled++
			}
		}
		if sampled != 10 || tone && encoded < 6 {
			t.Fatalf("only %d encoded audio packets", encoded)
		}
	}
}
