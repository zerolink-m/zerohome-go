//go:build linux && webrtc_fixture

package httpapi

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pion/ice/v4"
	"github.com/pion/stun/v3"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const turnMediaURL = "turn:127.0.0.1:3478?transport=udp"

// Run through scripts/staging/browser/turn-media.sh. This test negotiates
// directly with Pion; the production signaling path and peer stay unchanged.
func TestStagingBrowserTURNMedia(t *testing.T) {
	driver := os.Getenv("ZEROHOME_TURN_MEDIA_DRIVER")
	if driver == "" {
		t.Skip("requires the isolated TURN media runner")
	}
	interfaces, err := net.Interfaces()
	if err != nil || len(interfaces) != 1 || interfaces[0].Flags&(net.FlagLoopback|net.FlagUp) != net.FlagLoopback|net.FlagUp {
		t.Fatalf("expected only an active loopback interface; found %v (error: %v)", interfaces, err)
	}
	secret, err := io.ReadAll(io.LimitReader(os.Stdin, 66))
	if err != nil || len(secret) != 65 || secret[64] != '\n' {
		t.Fatal("expected a throwaway 32-byte hex secret on stdin")
	}
	if _, err := hex.DecodeString(string(secret[:64])); err != nil {
		t.Fatal("invalid secret on stdin")
	}
	if err := waitForTURNMedia(t.Context()); err != nil {
		t.Fatal(err)
	}
	cfg, err := (store.WebRTCICEConfig{
		TURNServer: turnMediaURL, TURNSecret: string(secret[:64]), CredentialTTLSeconds: 60,
	}).ClientICE(time.Now(), 0)
	clear(secret)
	if err != nil || len(cfg.Servers) != 1 || len(cfg.Servers[0].URLs) != 1 || cfg.Servers[0].URLs[0] != turnMediaURL {
		t.Fatal("expected one local UDP TURN server")
	}
	srv := cfg.Servers[0]

	var settings webrtc.SettingEngine
	settings.SetNetworkTypes([]webrtc.NetworkType{webrtc.NetworkTypeUDP4})
	settings.SetIncludeLoopbackCandidate(true)
	settings.SetICEMulticastDNSMode(ice.MulticastDNSModeDisabled)
	settings.SetIPFilter(func(ip net.IP) bool { return ip.Equal(net.IPv4(127, 0, 0, 1)) })
	var codecs webrtc.MediaEngine
	vp8 := webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000}
	if err := codecs.RegisterCodec(webrtc.RTPCodecParameters{RTPCodecCapability: vp8, PayloadType: 96}, webrtc.RTPCodecTypeVideo); err != nil {
		t.Fatal(err)
	}
	pc, err := webrtc.NewAPI(webrtc.WithSettingEngine(settings), webrtc.WithMediaEngine(&codecs)).NewPeerConnection(webrtc.Configuration{
		ICETransportPolicy: webrtc.ICETransportPolicyRelay,
		ICEServers:         []webrtc.ICEServer{{URLs: srv.URLs, Username: srv.Username, Credential: srv.Credential}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	track, err := webrtc.NewTrackLocalStaticSample(vp8, "synthetic", "turn-media")
	if err != nil {
		t.Fatal(err)
	}
	transceiver, err := pc.AddTransceiverFromTrack(track, webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionSendonly})
	if err != nil {
		t.Fatal(err)
	}
	connected := make(chan struct{}, 1)
	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		if state == webrtc.PeerConnectionStateConnected {
			select {
			case connected <- struct{}{}:
			default:
			}
		}
	})
	gathered := webrtc.GatheringCompletePromise(pc)
	offer, err := pc.CreateOffer(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := pc.SetLocalDescription(offer); err != nil {
		t.Fatal(err)
	}
	select {
	case <-gathered:
	case <-time.After(5 * time.Second):
		t.Fatal("Pion relay gathering timed out")
	}
	localOffer := pc.LocalDescription()
	if !strings.Contains(localOffer.SDP, " typ relay") {
		t.Fatal("Pion gathered no relay candidate")
	}

	// Reuse the synthetic 16x16 VP8 payloads from TestWebRTCFixtureLoopback.
	key, err := hex.DecodeString("1002009d012a100010000047088585888584880202000c0d6000feffab5080")
	if err != nil {
		t.Fatal(err)
	}
	delta, err := hex.DecodeString("b101000510ac00180018582ff400080000")
	if err != nil {
		t.Fatal(err)
	}

	// Use one local, non-trickle signaling exchange. Only the derived
	// short-lived credential reaches the browser; it is not logged or in argv.
	var answered atomic.Bool
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = io.WriteString(w, `<!doctype html><title>TURN fixture</title><video muted playsinline></video>`)
	})
	mux.HandleFunc("GET /offer", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(struct {
			Offer      *webrtc.SessionDescription `json:"offer"`
			ICEServers []store.WebRTCICEServer    `json:"iceServers"`
		}{localOffer, cfg.Servers})
	})
	mux.HandleFunc("POST /answer", func(w http.ResponseWriter, r *http.Request) {
		var answer webrtc.SessionDescription
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&answer); err != nil || answer.Type != webrtc.SDPTypeAnswer {
			http.Error(w, "expected one SDP answer", http.StatusBadRequest)
			return
		}
		if !answered.CompareAndSwap(false, true) || pc.SetRemoteDescription(answer) != nil {
			http.Error(w, "Pion rejected answer", http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	transport := transceiver.Sender().Transport().ICETransport()
	mux.HandleFunc("GET /pair", func(w http.ResponseWriter, _ *http.Request) {
		local, remote, err := selectedTURNMediaPorts(transport)
		if err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode([2]uint16{local, remote})
	})
	h := httptest.NewServer(mux)
	defer h.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	browser := exec.CommandContext(ctx, "node", driver, os.Getenv("ZEROHOME_TURN_MEDIA_PLAYWRIGHT"), os.Getenv("ZEROHOME_TURN_MEDIA_CHROMIUM"), h.URL)
	browser.Cancel = func() error { return browser.Process.Signal(os.Interrupt) }
	browser.WaitDelay = 2 * time.Second
	type browserResult struct {
		output []byte
		err    error
	}
	browserDone := make(chan struct{})
	var result browserResult
	go func() {
		result.output, result.err = browser.CombinedOutput()
		close(browserDone)
	}()
	defer func() {
		cancel()
		<-browserDone
		t.Logf("%s", result.output)
	}()

	select {
	case <-connected:
	case <-browserDone:
		t.Fatalf("Chromium exited before Pion connected: %v", result.err)
	case <-ctx.Done():
		t.Fatal("Pion did not connect")
	}
	if _, _, err := selectedTURNMediaPorts(transport); err != nil {
		t.Fatal(err)
	}

	// Send a repeating keyframe and deltas at 10 fps until Chromium confirms
	// playback. The browser's own deadline makes failure paths bounded.
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for i := 0; ; i++ {
		frame := delta
		if i%5 == 0 {
			frame = key
		}
		if err := track.WriteSample(media.Sample{Data: frame, Duration: 100 * time.Millisecond}); err != nil {
			t.Fatalf("write synthetic frame: %v", err)
		}
		select {
		case <-browserDone:
			if result.err != nil {
				t.Fatal(result.err)
			}
			return
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("Chromium did not confirm relay playback")
		}
	}
}

func selectedTURNMediaPorts(transport *webrtc.ICETransport) (uint16, uint16, error) {
	pair, err := transport.GetSelectedCandidatePair()
	if err != nil || pair == nil {
		return 0, 0, fmt.Errorf("no Pion selected candidate pair: %v", err)
	}
	for _, c := range []*webrtc.ICECandidate{pair.Local, pair.Remote} {
		if c == nil || c.Typ != webrtc.ICECandidateTypeRelay || c.Protocol != webrtc.ICEProtocolUDP ||
			c.Address != "127.0.0.1" || c.Port < 49160 || c.Port > 49169 {
			return 0, 0, fmt.Errorf("Pion selected a candidate outside the coturn relay range: %v", c)
		}
	}
	if pair.Local.Port == pair.Remote.Port {
		return 0, 0, errors.New("Pion did not select two distinct coturn allocations")
	}
	return pair.Local.Port, pair.Remote.Port, nil
}

func waitForTURNMedia(ctx context.Context) error {
	conn, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 3478})
	if err != nil {
		return err
	}
	defer conn.Close()
	buf := make([]byte, 2048)
	until := time.Now().Add(5 * time.Second)
	for time.Now().Before(until) && ctx.Err() == nil {
		msg := stun.MustBuild(stun.TransactionID, stun.BindingRequest, stun.Fingerprint)
		if err := conn.SetDeadline(time.Now().Add(200 * time.Millisecond)); err != nil {
			return err
		}
		if _, err := conn.Write(msg.Raw); err == nil {
			if n, err := conn.Read(buf); err == nil {
				res := &stun.Message{Raw: buf[:n]}
				if res.Decode() == nil && res.Type == stun.BindingSuccess && res.TransactionID == msg.TransactionID {
					return nil
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	return errors.New("local coturn did not answer a STUN Binding request")
}
