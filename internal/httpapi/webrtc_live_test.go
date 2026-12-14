//go:build webrtc_fixture

package httpapi

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pion/rtp/codecs"
	"github.com/pion/webrtc/v4"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/relay"
	"github.com/zerolink-m/zerohome-go/internal/media/webrtcpeer"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type liveTestRepo struct {
	accountRepository
	webRTCTestWatchRecorder
}

func liveTestConfig(t *testing.T) (LiveWebRTC, liveTestRepo, context.CancelFunc) {
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	hub := ingest.New(0, 0)
	cfg := LiveWebRTC{NodeID: "test", Holder: "worker", Producer: relay.Producer{
		Hub: hub, Generation: hub.Reset(nil), LeaseContext: ctx,
		Lease: store.ClusterLease{OwnerNodeID: "test", Holder: "worker", Function: "ingest", ResourceID: 42, Generation: 9, ExpiresAt: time.Now().Unix() + 60},
	}, Authorize: func(_ context.Context, id int64, a WebRTCAccess) error {
		if id != 42 || a.Principal != webRTCTestPrincipal {
			return errors.New("denied")
		}
		return nil
	}}
	release := make(chan struct{})
	close(release)
	repo := liveTestRepo{webRTCTestWatchRecorder: webRTCTestWatchRecorder{calls: make(chan webRTCTestWatchCall, 2), release: release}}
	repo.checkSession = func(_ context.Context, raw, _ string, _ time.Time) (store.Principal, error) {
		if raw == webRTCTestToken {
			return webRTCTestPrincipal, nil
		}
		return store.Principal{UserID: 99, SessionID: 1}, nil
	}
	return cfg, repo, cancel
}

func TestWebRTCLiveBinding(t *testing.T) {
	cfg, repo, cancel := liveTestConfig(t)
	h, err := NewWithAccountsAndMedia("", repo, AuthConfig{}, MediaConfig{})
	if err != nil || h.(*server).webRTCSource != nil {
		t.Fatalf("default handler: %v", err)
	}
	for _, change := range []func(*LiveWebRTC){
		func(c *LiveWebRTC) { c.Authorize = nil }, func(c *LiveWebRTC) { c.Holder = "other" },
		func(c *LiveWebRTC) { c.Producer.Generation++ }, func(c *LiveWebRTC) { c.Producer.Lease.ExpiresAt = 1 },
		func(c *LiveWebRTC) { c.Producer.LeaseContext = context.Background() },
	} {
		bad := cfg
		change(&bad)
		if _, input, err := NewWithLiveWebRTC("", repo, AuthConfig{}, MediaConfig{}, bad); err == nil || input != nil {
			t.Fatal("accepted invalid source")
		}
	}
	h, in, err := NewWithLiveWebRTC("", repo, AuthConfig{}, MediaConfig{}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodGet, "/v1/cams/42/webrtc?token="+webRTCTestToken, nil)
	r.Header.Set("Upgrade", "websocket")
	r.Header.Set("Connection", "Upgrade")
	r.Header.Set("X-Real-IP", "127.0.0.1")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusForbidden {
		t.Fatalf("non-loopback status %d", w.Code)
	}
	if _, err := in.source.Open(t.Context(), 43, nil); err == nil {
		t.Fatal("opened wrong camera")
	}
	if err := in.WriteOpus([]byte{1}); !errors.Is(err, webrtcpeer.ErrAudioDisabled) {
		t.Fatal(err)
	}
	if err := in.WriteVP8(nil, time.Second); !errors.Is(err, webrtcpeer.ErrInvalidFrame) {
		t.Fatal(err)
	}
	p := &liveWebRTCPeer{ready: true, needKey: true, video: make(chan webrtcpeer.EncodedFrame, 1)}
	in.source.viewers[p] = struct{}{}
	write := func(b byte) {
		data := []byte{b}
		if err := in.WriteVP8(data, time.Second/30); err != nil {
			t.Fatal(err)
		}
		data[0] = 9
	}
	write(1)
	write(2)
	write(3)
	if len(p.video) != 1 || (<-p.video).Data[0] != 2 {
		t.Fatal("frame ownership or startup keyframe")
	}
	write(5)
	write(6)
	if len(p.video) != 1 || (<-p.video).Data[0] != 6 {
		t.Fatal("did not resync at keyframe after overflow")
	}
	cancel()
	if err := in.WriteVP8([]byte{2}, time.Second); err == nil {
		t.Fatal("published after lease loss")
	}
}

func TestWebRTCLiveLoopback(t *testing.T) {
	for _, cause := range []string{"lease", "generation", "disconnect", "generation before answer"} {
		t.Run(cause, func(t *testing.T) {
			ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			deadline, _ := ctx.Deadline()
			cfg, repo, cancel := liveTestConfig(t)
			cfg.Audio = cause == "lease"
			h, in, err := NewWithLiveWebRTC("", repo, AuthConfig{}, MediaConfig{}, cfg)
			if err != nil {
				t.Fatal(err)
			}
			stats := &h.(*server).stats
			srv := httptest.NewServer(h)
			defer srv.Close()
			base := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/cams/"
			for _, path := range []string{"43/webrtc?token=" + webRTCTestToken, "42/webrtc?token=" + strings.ToLower(webRTCTestToken)} {
				c, res, err := websocket.DefaultDialer.DialContext(ctx, base+path, nil)
				if c != nil {
					c.Close()
				}
				if res != nil {
					res.Body.Close()
				}
				if err == nil || res == nil || res.StatusCode != http.StatusForbidden {
					t.Fatalf("expected pre-upgrade denial: %v", err)
				}
			}
			conn, _, err := websocket.DefaultDialer.DialContext(ctx, base+"42/webrtc?token="+webRTCTestToken, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			_ = conn.SetReadDeadline(deadline)
			offer := readWebRTCTestSignal(t, conn)
			if strings.Contains(offer.SDP, "m=audio ") != cfg.Audio || len(repo.calls) != 0 {
				t.Fatal("unexpected audio or premature telemetry")
			}
			if stats.activeWebRTC.Load() != 0 {
				t.Fatal("unauthorized or unanswered peer counted")
			}
			var peer *liveWebRTCPeer
			in.source.mu.Lock()
			for p := range in.source.viewers {
				peer = p
			}
			in.source.mu.Unlock()
			if peer == nil {
				t.Fatal("missing viewer")
			}
			if cause != "generation before answer" {
				key, err := hex.DecodeString("1002009d012a100010000047088585888584880202000c0d6000feffab5080")
				if err != nil {
					t.Fatal(err)
				}
				tone := webRTCFixtureTone(t)
				go func() {
					tick := time.NewTicker(20 * time.Millisecond)
					defer tick.Stop()
					for {
						select {
						case <-ctx.Done():
							return
						case <-tick.C:
							if in.WriteVP8(key, 20*time.Millisecond) != nil {
								return
							}
							if cfg.Audio && in.WriteOpus(tone) != nil {
								return
							}
						}
					}
				}()
				tracks := answerWebRTCFixture(t, ctx, conn, offer.SDP, cfg.Audio)
				video := tracks[webrtc.RTPCodecTypeVideo]
				_ = video.SetReadDeadline(deadline)
				for range 2 {
					pkt, _, err := video.ReadRTP()
					if err != nil {
						t.Fatal(err)
					}
					var vp8 codecs.VP8Packet
					if got, err := vp8.Unmarshal(pkt.Payload); err != nil || !bytes.Equal(got, key) {
						t.Fatal("wrong VP8")
					}
				}
				if cfg.Audio {
					a := tracks[webrtc.RTPCodecTypeAudio]
					_ = a.SetReadDeadline(deadline)
					for {
						pkt, _, err := a.ReadRTP()
						if err != nil {
							t.Fatal(err)
						}
						if bytes.Equal(pkt.Payload, tone) {
							break
						}
					}
				}
				select {
				case call := <-repo.calls:
					if call.id != 42 || call.actor == nil || *call.actor != webRTCTestPrincipal {
						t.Fatal("wrong first-frame attribution")
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			if cause != "generation before answer" {
				// Compare the wire representation, not int64 counters with decoded float64 values.
				payload, err := json.Marshal(stats.streams())
				if err != nil {
					t.Fatal(err)
				}
				var streams any
				if err := json.Unmarshal(payload, &streams); err != nil {
					t.Fatal(err)
				}
				assertSessionItemJSON(t, streams, `{"active_streams":{"hls":null,"webrtc":1,"legacy":null,"fmp4":0,"total":1},"total_clients":1}`)
			}
			switch cause {
			case "lease":
				cancel()
			case "disconnect":
				conn.Close()
			default:
				cfg.Producer.Hub.Reset(nil)
			}
			select {
			case <-peer.Done():
			case <-ctx.Done():
				t.Fatal("peer leaked")
			}
			if err := peer.Close(); err != nil {
				t.Fatal(err)
			}
			if got := stats.activeWebRTC.Load(); got != 0 {
				t.Fatalf("after termination and repeated close: %d peers", got)
			}
			if cause != "disconnect" {
				if err := in.WriteVP8([]byte{2}, time.Second); err == nil {
					t.Fatal("stale publisher")
				}
				_, _, err := conn.ReadMessage()
				var timeout net.Error
				if err == nil || errors.As(err, &timeout) && timeout.Timeout() {
					t.Fatal("signaling remained open")
				}
			}
			if len(repo.calls) != 0 {
				t.Fatal("unexpected first-frame metric")
			}
		})
	}
}
