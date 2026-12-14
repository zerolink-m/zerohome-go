package httpapi

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/relay"
	"github.com/zerolink-m/zerohome-go/internal/media/webrtcsignal"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

func TestCameraCapabilities(t *testing.T) {
	t.Setenv("ZEROHOME_TEST_HLS_FRAMED", "1")
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	opts, _ := scratchHLSOptions(t)
	const boxes = "\x00\x00\x00\x08ftyp\x00\x00\x00\x08moof\x00\x00\x00\x15mdatgeneration-1\n"
	run := func(ctx context.Context, hub *ingest.Hub, gen uint64) error {
		if err := hub.Feed(gen, []byte(boxes)); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	}
	m, err := StartCameraMedia(ctx, 42, run, cameraMediaRetry, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	repo := &snapshotRepo{}
	repo.p = store.Principal{UserID: 5, SessionID: 9}
	plain, input, err := NewWithCameraCapabilities("", repo, AuthConfig{}, MediaConfig{}, m, nil, nil)
	if err != nil || input != nil || plain.(*server).cameraSnapshot != nil || plain.(*server).webRTCSource != nil {
		t.Fatalf("optional routes not disabled: %v", err)
	}
	img := snapshotImage(t)
	extract := func(_ context.Context, r io.Reader, w io.Writer) error {
		if data, err := io.ReadAll(r); err != nil || string(data) != boxes {
			return errors.New("unexpected snapshot source")
		}
		_, err := w.Write(img)
		return err
	}
	live := cameraCapabilitiesLive(ctx, m, repo)
	bind := func(cfg LiveWebRTC) (http.Handler, *WebRTCEncoderInput, error) {
		return NewWithCameraCapabilities("", repo, AuthConfig{}, MediaConfig{}, m, extract, &cfg)
	}
	for name, change := range map[string]func(*LiveWebRTC){
		"other camera": func(c *LiveWebRTC) { c.Producer.Lease.ResourceID++ },
		"other hub": func(c *LiveWebRTC) {
			c.Producer.Hub = ingest.New(0, 0)
			c.Producer.Generation = c.Producer.Hub.Reset(nil)
		},
		"wrong generation":     func(c *LiveWebRTC) { c.Producer.Generation++ },
		"missing access check": func(c *LiveWebRTC) { c.Authorize = nil },
	} {
		bad := live
		change(&bad)
		if h, in, err := bind(bad); err == nil || h != nil || in != nil {
			t.Fatalf("accepted %s", name)
		}
	}
	h, in, err := bind(live)
	if err != nil {
		t.Fatal(err)
	}
	// Keep an authorized signaling session open while reading the same generation.
	cameraCapabilitiesOffer(t, ctx, h)
	get := cameraCapabilitiesGET(t, ctx, h)
	playlist := string(get(cameraMediaPlaylist))
	if string(get(localHLSTestBase+scratchHLSSegmentName(t, playlist))) != "generation-1" || string(get(cameraMediaStream)) != boxes {
		t.Fatal("wrong HLS or fMP4 source")
	}
	if !bytes.Equal(get(snapshotPath), img) || repo.checks != 2 {
		t.Fatal("expected authorized JPEG and access recheck")
	}
	cancel()
	if err := in.WriteVP8([]byte{2}, time.Second); err == nil {
		t.Fatal("published after lease cancellation")
	}
}

func cameraCapabilitiesLive(ctx context.Context, m *CameraMedia, repo *snapshotRepo) LiveWebRTC {
	return LiveWebRTC{NodeID: "test", Holder: "worker", Producer: relay.Producer{
		Hub: m.stream.hub, Generation: m.stream.hub.Generation().ID, LeaseContext: ctx,
		Lease: store.ClusterLease{OwnerNodeID: "test", Holder: "worker", Function: "ingest", ResourceID: 42, Generation: 9, ExpiresAt: time.Now().Unix() + 60},
	}, Authorize: func(_ context.Context, id int64, a WebRTCAccess) error {
		if id != 42 || a.Principal != repo.p {
			return store.ErrForbidden
		}
		return nil
	}}
}

func cameraCapabilitiesGET(t *testing.T, ctx context.Context, h http.Handler) func(string) []byte {
	t.Helper()
	return func(path string) []byte {
		t.Helper()
		rctx, stop := context.WithCancel(ctx)
		defer stop()
		w := &cameraStreamRecorder{ResponseRecorder: httptest.NewRecorder()}
		w.onFlush = func() {
			if w.flushes == 2 {
				stop()
			}
		}
		h.ServeHTTP(w, localHLSTestRequest(http.MethodGet, path, localHLSTestSession).WithContext(rctx))
		if w.Code != http.StatusOK {
			t.Fatalf("%s: %d %q", path, w.Code, w.Body)
		}
		return w.Body.Bytes()
	}
}

func cameraCapabilitiesOffer(t *testing.T, ctx context.Context, h http.Handler) (*websocket.Conn, string) {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	base := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/cams/"
	dialer := websocket.Dialer{}
	wrong, res, err := dialer.DialContext(ctx, base+"43/webrtc?token="+localHLSTestSession, nil)
	if wrong != nil {
		wrong.Close()
	}
	if res != nil {
		res.Body.Close()
	}
	if err == nil || res == nil || res.StatusCode != http.StatusForbidden {
		t.Fatalf("expected cross-camera denial before upgrade: %v", err)
	}
	conn, _, err := dialer.DialContext(ctx, base+"42/webrtc?token="+localHLSTestSession, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	deadline, _ := ctx.Deadline()
	_ = conn.SetReadDeadline(deadline)
	var offer webrtcsignal.Message
	if err := conn.ReadJSON(&offer); err != nil || offer.Type != webrtcsignal.Offer || !strings.Contains(offer.SDP, "m=video ") {
		t.Fatalf("expected video offer: %v", err)
	}
	return conn, offer.SDP
}
