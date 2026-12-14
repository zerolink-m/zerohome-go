package httpapi

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/gorilla/websocket"
	"github.com/pion/ice/v4"
	"github.com/pion/rtp/codecs"
	"github.com/pion/webrtc/v4"
	"github.com/zerolink-m/zerohome-go/internal/media/webrtcpeer"
	"github.com/zerolink-m/zerohome-go/internal/media/webrtcsignal"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const webRTCTestToken = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopq"

var webRTCTestPrincipal = store.Principal{UserID: 10, SessionID: 11}

type webRTCTestSource struct {
	authorize func(context.Context, int64, WebRTCAccess) error
	open      func(context.Context, int64, func()) (WebRTCPeer, error)
}

func (s webRTCTestSource) Authorize(ctx context.Context, id int64, access WebRTCAccess) error {
	return s.authorize(ctx, id, access)
}

func (s webRTCTestSource) Open(ctx context.Context, id int64, onFirstVideoFrame func()) (WebRTCPeer, error) {
	return s.open(ctx, id, onFirstVideoFrame)
}

type webRTCTestPeer struct {
	*webrtcpeer.Peer
	closed chan struct{}
}

func (p webRTCTestPeer) Close() error {
	defer close(p.closed)
	return p.Peer.Close()
}

type webRTCTestWatchCall struct {
	activityCall
	ctx context.Context
}

type webRTCTestWatchRecorder struct {
	iceShareRepo
	calls   chan webRTCTestWatchCall
	release <-chan struct{}
}

func (r webRTCTestWatchRecorder) RecordCameraWatched(ctx context.Context, id int64, actor *store.Principal, at time.Time) error {
	r.calls <- webRTCTestWatchCall{activityCall{"watched", id, actor, at}, ctx}
	select {
	case <-r.release:
	case <-ctx.Done():
	}
	return errors.New("synthetic telemetry error")
}

func TestWebRTCWSLoopbackVP8(t *testing.T) {
	t.Run("session viewer", func(t *testing.T) { testWebRTCWSLoopbackVP8(t, false) })
	t.Run("share viewer", func(t *testing.T) { testWebRTCWSLoopbackVP8(t, true) })
}

func testWebRTCWSLoopbackVP8(t *testing.T, share bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	opened := make(chan webRTCTestPeer, 1)
	scope := store.ShareScope{Type: "stream", DeviceType: "cams", DeviceID: 42}
	token := webRTCTestToken
	wantActor := &webRTCTestPrincipal
	wantAccess := WebRTCAccess{Principal: webRTCTestPrincipal}
	if share {
		token = localHLSTestShare(t, "stream", 42, 1060)
		wantActor = nil
		wantAccess = WebRTCAccess{Share: ShareToken{ID: 7, UserID: 11, ShareScope: scope, IssuedAt: 1000, ExpiresAt: 1060}}
	}
	source := webRTCTestSource{
		authorize: func(_ context.Context, id int64, access WebRTCAccess) error {
			if id != 42 || access != wantAccess {
				return errors.New("unexpected synthetic camera or access")
			}
			return nil
		},
		open: func(_ context.Context, id int64, onFirstVideoFrame func()) (WebRTCPeer, error) {
			if id != 42 {
				return nil, errors.New("unexpected synthetic camera")
			}
			peer, err := webrtcpeer.New(webrtcpeer.Options{OnFirstVideoFrame: onFirstVideoFrame})
			if err != nil {
				return nil, err
			}
			p := webRTCTestPeer{peer, make(chan struct{})}
			opened <- p
			return p, nil
		},
	}
	release := make(chan struct{})
	defer close(release)
	repo := webRTCTestWatchRecorder{
		iceShareRepo: iceShareRepo{
			iceSessionRepo{checkSession: func(_ context.Context, raw, ua string, _ time.Time) (store.Principal, error) {
				if share || raw != webRTCTestToken || ua != "LocalTest/1" {
					return store.Principal{}, store.ErrTokenInvalid
				}
				return webRTCTestPrincipal, nil
			}},
			func(_ context.Context, id int64, got store.ShareScope) error {
				if !share || id != 7 || got != scope {
					return store.ErrShareNotFound
				}
				return nil
			},
		},
		calls: make(chan webRTCTestWatchCall, 2), release: release,
	}
	s := &server{now: func() time.Time { return localHLSTestNow }, sessions: repo}
	s.authConfig.ShareSecret = shareAccessTestSecret
	handlerDone := make(chan struct{})
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(handlerDone)
		// Simulate the real API wrapper; Gorilla must unwrap it to hijack.
		wrapped := &responseWriter{ResponseWriter: w, now: s.now, info: requestInfo{start: s.now()}}
		if !s.serveWebRTCWS(wrapped, r, source) {
			http.NotFound(w, r)
		}
	}))
	defer h.Close()
	conn, res, err := websocket.DefaultDialer.DialContext(ctx, "ws"+strings.TrimPrefix(h.URL, "http")+"/v1/cams/42/webrtc?token="+dashShareAccessFixture(token),
		http.Header{"Origin": {h.URL}, "User-Agent": {"LocalTest/1"}})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if res.Header.Get("Cache-Control") != "private, no-store" {
		t.Fatal("upgrade response is cacheable")
	}
	_ = conn.SetReadDeadline(deadline)
	_ = conn.SetWriteDeadline(deadline)
	offer := readWebRTCTestSignal(t, conn)
	if offer.Type != webrtcsignal.Offer || !strings.Contains(offer.SDP, "a=sendonly\r\n") {
		t.Fatal("expected server's send-only offer")
	}
	p := <-opened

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
	receiver, err := webrtc.NewAPI(webrtc.WithSettingEngine(settings), webrtc.WithMediaEngine(&media)).NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.GracefulClose()
	tracks := make(chan *webrtc.TrackRemote, 1)
	receiver.OnTrack(func(track *webrtc.TrackRemote, _ *webrtc.RTPReceiver) { tracks <- track })
	if err := receiver.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: offer.SDP}); err != nil {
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
	// Use the socket to trickle candidates before the answer. Do not duplicate
	// them inline, so the real peer must process the queued signaling messages.
	var lines []string
	count := 0
	mid := "0"
	for _, line := range strings.Split(receiver.LocalDescription().SDP, "\r\n") {
		switch {
		case strings.HasPrefix(line, "a=candidate:"):
			count++
			writeWebRTCTestSignal(t, conn, webrtcsignal.Message{Type: webrtcsignal.ICECandidate,
				Candidate: &webrtcsignal.Candidate{Line: strings.TrimPrefix(line, "a="), SDPMid: &mid}})
		case line == "a=end-of-candidates":
		default:
			lines = append(lines, line)
		}
	}
	if count == 0 {
		t.Fatal("missing receiver candidates")
	}
	writeWebRTCTestSignal(t, conn, webrtcsignal.Message{Type: webrtcsignal.ICECandidate})
	if s.stats.activeWebRTC.Load() != 0 {
		t.Fatal("signaling counted as a connected peer")
	}
	writeWebRTCTestSignal(t, conn, webrtcsignal.Message{Type: webrtcsignal.Answer, SDP: strings.Join(lines, "\r\n")})
	if err := p.WaitConnected(ctx); err != nil {
		t.Fatal(err)
	}
	if s.stats.activeWebRTC.Load() != 1 {
		t.Fatal("connected peer not counted before video")
	}
	select {
	case <-repo.calls:
		t.Fatal("signaling or connection alone recorded a watch")
	default:
	}

	// Synthetic 16x16 black VP8 keyframe, no capture or provider involved.
	frame, err := hex.DecodeString("1002009d012a100010000047088585888584880202000c0d6000feffab5080")
	if err != nil {
		t.Fatal(err)
	}
	if err := p.WriteVideoFrame(frame, 40*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	var call webRTCTestWatchCall
	select {
	case call = <-repo.calls:
	case <-ctx.Done():
		t.Fatal("first video frame did not record a watch")
	}
	if call.id != 42 || !call.at.Equal(localHLSTestNow) ||
		(call.actor == nil) != (wantActor == nil) || wantActor != nil && *call.actor != *wantActor {
		t.Fatalf("unexpected activity call: %+v, want camera 42 with actor %+v", call.activityCall, wantActor)
	}
	if deadline, ok := call.ctx.Deadline(); !ok || time.Until(deadline) > deviceActivityTimeout {
		t.Fatal("activity write did not get a bounded context")
	}
	// The recorder is still blocked. A second video frame must go through.
	if err := p.WriteVideoFrame(frame, 40*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	select {
	case track := <-tracks:
		_ = track.SetReadDeadline(deadline)
		for range 2 {
			pkt, _, err := track.ReadRTP()
			if err != nil {
				t.Fatal(err)
			}
			var vp8 codecs.VP8Packet
			got, err := vp8.Unmarshal(pkt.Payload)
			if err != nil || !bytes.Equal(got, frame) || !pkt.Marker {
				t.Fatalf("unexpected VP8 packet: %x, %v", got, err)
			}
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-p.closed:
	case <-ctx.Done():
		t.Fatal("peer was not closed on disconnect")
	}
	select {
	case <-handlerDone:
	case <-ctx.Done():
		t.Fatal("WebSocket handler waited for telemetry")
	}
	if s.stats.activeWebRTC.Load() != 0 {
		t.Fatal("disconnected peer still counted")
	}
	if err := call.ctx.Err(); err != nil {
		t.Fatalf("disconnect canceled telemetry: %v", err)
	}
	select {
	case <-repo.calls:
		t.Fatal("later video frame recorded another watch")
	default:
	}
}

func TestWebRTCWSPreUpgrade(t *testing.T) {
	now := time.Unix(1000, 0)
	scope := store.ShareScope{Type: "stream", DeviceType: "cams", DeviceID: 42}
	sign := func(kind string, id, exp int64) string {
		t.Helper()
		claims := jwt.MapClaims{"sha_id": 7, "user_id": 10, "type": kind, "device_type": "cams", "device_id": id, "iat": 950, "exp": exp}
		raw, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(shareAccessTestSecret))
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	live := sign("stream", 42, 1060)
	for _, tc := range []struct {
		name, path, query, header, origin, method string
		disabled, notUpgrade, unavailable         bool
		status, sessions, shares, visibility      int
		sessionErr, shareErr                      error
	}{
		{name: "disabled", disabled: true, status: 404},
		{name: "different route", path: "/v1/cams/42/wrong", status: 404},
		{name: "wrong method", method: "POST", status: 405},
		{name: "no upgrade", notUpgrade: true, status: 400},
		{name: "invalid camera ID", path: "/v1/cams/0/webrtc", status: 400},
		{name: "cross-origin", origin: "http://attacker.example", status: 403},
		{name: "wrong scheme", origin: "https://example.com", status: 403},
		{name: "wrong port", origin: "http://example.com:81", status: 403},
		{name: "header only", header: "Bearer " + webRTCTestToken, status: 403},
		{name: "invalid query, valid header", query: "?token=bogus", header: "Bearer " + webRTCTestToken, status: 403},
		{name: "expired session", query: "?token=" + webRTCTestToken, sessionErr: store.ErrTokenExpired, sessions: 1, status: 403},
		{name: "UA mismatch", query: "?token=" + webRTCTestToken, sessionErr: store.ErrUserAgentMismatch, sessions: 1, status: 403},
		{name: "hidden camera", query: "?token=" + webRTCTestToken, unavailable: true, sessions: 1, visibility: 1, status: 403},
		{name: "wrong camera", query: "?token=" + sign("stream", 43, 1060), status: 403},
		{name: "wrong scope", query: "?token=" + sign("record", 42, 1060), status: 403},
		{name: "expired share", query: "?token=" + sign("stream", 42, 1000), status: 403},
		{name: "revoked share", query: "?token=" + live, shareErr: store.ErrShareNotFound, shares: 1, status: 403},
		{name: "share camera unavailable", query: "?token=" + live, unavailable: true, shares: 1, visibility: 1, status: 403},
		{name: "valid dashed share reaches upgrade validation", query: "?token=invalid&token=" + dashShareAccessFixture(live), shares: 1, visibility: 1, status: 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sessions, shares, visibility int
			repo := iceShareRepo{
				iceSessionRepo{checkSession: func(_ context.Context, raw, ua string, at time.Time) (store.Principal, error) {
					sessions++
					if raw != webRTCTestToken || ua != "LocalTest/1" || !at.Equal(now) {
						t.Fatal("unexpected session check")
					}
					return webRTCTestPrincipal, tc.sessionErr
				}},
				func(_ context.Context, shareID int64, got store.ShareScope) error {
					shares++
					if shareID != 7 || got != scope {
						t.Fatal("unexpected share check")
					}
					return tc.shareErr
				},
			}
			s, err := newServer("", func() time.Time { return now }, repo)
			if err != nil {
				t.Fatal(err)
			}
			s.authConfig.ShareSecret = shareAccessTestSecret
			var source WebRTCSource = webRTCTestSource{
				authorize: func(ctx context.Context, id int64, access WebRTCAccess) error {
					visibility++
					if _, ok := ctx.Deadline(); !ok || id != 42 || tc.visibility == 0 {
						t.Fatal("unexpected camera check")
					}
					if tc.shares != 0 && (access.Share.ShareScope != scope || access.Principal != (store.Principal{})) {
						t.Fatal("share access missing from camera check")
					}
					if tc.unavailable {
						return errors.New("private camera/provider details")
					}
					return nil
				},
				open: func(context.Context, int64, func()) (WebRTCPeer, error) {
					t.Fatal("peer opened before authorized upgrade")
					return nil, nil
				},
			}
			if tc.disabled {
				source = nil
			}
			path := tc.path
			if path == "" {
				path = "/v1/cams/42/webrtc"
			}
			r := httptest.NewRequest(tc.method, path+tc.query, nil)
			r.Header.Set("Authorization", tc.header)
			r.Header.Set("User-Agent", "LocalTest/1")
			if tc.origin != "" {
				r.Header.Set("Origin", tc.origin)
				r.Header.Set("X-Forwarded-Host", "attacker.example")
				r.Header.Set("X-Forwarded-Proto", "https")
			}
			if !tc.notUpgrade {
				r.Header.Set("Connection", "Upgrade")
				r.Header.Set("Upgrade", "websocket")
			}
			w := httptest.NewRecorder()
			if !s.serveWebRTCWS(w, r, source) {
				http.NotFound(w, r)
			}
			if w.Code != tc.status || sessions != tc.sessions || shares != tc.shares || visibility != tc.visibility {
				t.Fatalf("status=%d session checks=%d share checks=%d visibility checks=%d", w.Code, sessions, shares, visibility)
			}
			if strings.Contains(w.Body.String(), "provider details") || strings.Contains(w.Body.String(), webRTCTestToken) {
				t.Fatal("denial leaked private details")
			}
		})
	}
}

type webRTCTestSignalPeer struct {
	closed   chan struct{}
	received chan webrtcsignal.Message
}

func (p webRTCTestSignalPeer) CreateOffer(context.Context) (webrtcsignal.Message, error) {
	return webrtcsignal.Message{Type: webrtcsignal.Offer, SDP: "synthetic offer"}, nil
}

func (p webRTCTestSignalPeer) HandleSignal(msg webrtcsignal.Message) error {
	p.received <- msg
	if msg.SDP == "reject" || msg.Candidate != nil {
		return errors.New("private peer details")
	}
	return nil
}

func (p webRTCTestSignalPeer) Close() error {
	close(p.closed)
	return nil
}

func TestWebRTCWSProtocolBounds(t *testing.T) {
	for _, tc := range []struct {
		name          string
		answerTimeout time.Duration
		kind          int
		payload       string
		count         int
		calls         int
		closeCode     int
		message       string
		badCandidate  bool
	}{
		{name: "malformed JSON", kind: websocket.TextMessage, payload: "{", count: 1, closeCode: 1008, message: "Invalid signaling message"},
		{name: "wrong direction", kind: websocket.TextMessage, payload: `{"type":"offer","sdp":"v=0"}`, count: 1, closeCode: 1008, message: "Invalid signaling message"},
		{name: "binary", kind: websocket.BinaryMessage, payload: `{}`, count: 1, closeCode: 1003, message: "Expected text signaling"},
		{name: "fragmented oversized", kind: websocket.TextMessage, payload: strings.Repeat("a", webrtcsignal.MaxMessageBytes+1), count: 1, closeCode: 1009},
		{name: "duplicate answer", kind: websocket.TextMessage, payload: `{"type":"answer","sdp":"v=0"}`, count: 2, calls: 1, closeCode: 1008, message: "Signaling rejected"},
		{name: "rejected ICE is nonfatal", badCandidate: true, kind: websocket.TextMessage, payload: `{"type":"answer","sdp":"v=0"}`, count: 2, calls: 2, closeCode: 1008, message: "Signaling rejected"},
		{name: "peer rejection", kind: websocket.TextMessage, payload: `{"type":"answer","sdp":"reject"}`, count: 1, calls: 1, closeCode: 1008, message: "Signaling rejected"},
		{name: "signal count", kind: websocket.TextMessage, payload: `{"type":"ice_candidate"}`, count: webRTCWSMaxSignals + 1, calls: webRTCWSMaxSignals, closeCode: 1008, message: "Too many signaling messages"},
		{name: "answer timeout after candidate", answerTimeout: 200 * time.Millisecond, kind: websocket.TextMessage, payload: `{"type":"ice_candidate"}`, count: 1, calls: 1, closeCode: 1008, message: "WebRTC answer timed out"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			deadline, _ := ctx.Deadline()
			p := webRTCTestSignalPeer{make(chan struct{}), make(chan webrtcsignal.Message, webRTCWSMaxSignals+1)}
			source := webRTCTestSource{open: func(context.Context, int64, func()) (WebRTCPeer, error) { return p, nil }}
			h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				u := websocket.Upgrader{}
				conn, err := u.Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer conn.Close()
				budget := tc.answerTimeout
				if budget == 0 {
					budget = webRTCWSAnswerTimeout
				}
				new(server).runWebRTCWS(r.Context(), conn, source, 42, budget, nil)
			}))
			defer h.Close()
			dialer := websocket.Dialer{WriteBufferSize: 1024}
			conn, _, err := dialer.DialContext(ctx, "ws"+strings.TrimPrefix(h.URL, "http"), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			_ = conn.SetReadDeadline(deadline)
			_ = conn.SetWriteDeadline(deadline)
			if offer := readWebRTCTestSignal(t, conn); offer.Type != webrtcsignal.Offer {
				t.Fatal("expected offer")
			}
			if tc.badCandidate {
				mid := "0"
				writeWebRTCTestSignal(t, conn, webrtcsignal.Message{Type: webrtcsignal.ICECandidate,
					Candidate: &webrtcsignal.Candidate{Line: "rejected by synthetic peer", SDPMid: &mid}})
				if msg := readWebRTCTestSignal(t, conn); msg.Type != webrtcsignal.Error || msg.ErrorText != "ICE candidate rejected" {
					t.Fatalf("unexpected candidate error %#v", msg)
				}
			}
			for range tc.count {
				if err := conn.WriteMessage(tc.kind, []byte(tc.payload)); err != nil {
					t.Fatal(err)
				}
			}
			if tc.message != "" {
				if msg := readWebRTCTestSignal(t, conn); msg.Type != webrtcsignal.Error || msg.ErrorText != tc.message {
					t.Fatalf("unexpected signaling error %#v", msg)
				}
			}
			if _, _, err := conn.ReadMessage(); !websocket.IsCloseError(err, tc.closeCode) {
				t.Fatalf("expected close code %d, got %v", tc.closeCode, err)
			}
			select {
			case <-p.closed:
			case <-ctx.Done():
				t.Fatal("peer was not closed on signaling failure")
			}
			if len(p.received) != tc.calls {
				t.Fatalf("peer saw %d signals, want %d", len(p.received), tc.calls)
			}
		})
	}
}

func readWebRTCTestSignal(t *testing.T, conn *websocket.Conn) webrtcsignal.Message {
	t.Helper()
	kind, data, err := conn.ReadMessage()
	if err != nil || kind != websocket.TextMessage {
		t.Fatalf("unexpected WebSocket message type %d: %v", kind, err)
	}
	msg, err := webrtcsignal.Decode(data)
	if err != nil {
		t.Fatal(err)
	}
	return msg
}

func writeWebRTCTestSignal(t *testing.T, conn *websocket.Conn, msg webrtcsignal.Message) {
	t.Helper()
	data, err := webrtcsignal.Encode(msg)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, data); err != nil {
		t.Fatal(err)
	}
}
