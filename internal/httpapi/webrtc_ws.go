package httpapi

import (
	"bufio"
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/zerolink-m/zerohome-go/internal/media/webrtcsignal"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const (
	webRTCWSAuthTimeout    = 5 * time.Second
	webRTCWSStartupTimeout = 10 * time.Second
	webRTCWSAnswerTimeout  = 30 * time.Second
	webRTCWSLifetime       = 5 * time.Minute
	webRTCWSWriteTimeout   = 3 * time.Second
	webRTCWSMaxSignals     = 128
)

// WebRTCAccess is the verified query credential. Exactly one of Principal
// and Share is populated.
type WebRTCAccess struct {
	Principal store.Principal
	Share     ShareToken
}

// WebRTCSource is a trusted, server-configured media adapter.
// Authorize checks existence and visibility/availability of the requested
// camera without opening media. Open creates a fresh peer for that camera.
// Both methods must honor cancellation; Open's context is for startup only.
// The returned peer owns and closes any associated media. Call onFirstVideoFrame,
// if non-nil, only after the peer successfully writes its first video frame.
type WebRTCSource interface {
	Authorize(ctx context.Context, cameraID int64, access WebRTCAccess) error
	Open(ctx context.Context, cameraID int64, onFirstVideoFrame func()) (WebRTCPeer, error)
}

// WebRTCPeer creates a gathered server offer and accepts an answer and/or
// browser ICE candidates. HandleSignal and Close must return promptly.
type WebRTCPeer interface {
	CreateOffer(context.Context) (webrtcsignal.Message, error)
	HandleSignal(webrtcsignal.Message) error
	Close() error
}

func (s *server) serveWebRTCWS(w http.ResponseWriter, r *http.Request, source WebRTCSource) bool {
	path, prefix := strings.CutPrefix(r.URL.Path, "/v1/cams/")
	rawID, suffix := strings.CutSuffix(path, "/webrtc")
	if source == nil || !prefix || !suffix || rawID == "" || strings.ContainsRune(rawID, '/') {
		return false
	}

	w.Header().Set("Cache-Control", "private, no-store")
	if r.ContentLength != 0 && r.ProtoMajor == 1 {
		w.Header().Set("Connection", "close")
		_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(webRTCWSWriteTimeout))
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return true
	}
	if r.ContentLength != 0 || !websocket.IsWebSocketUpgrade(r) {
		http.Error(w, "Expected a WebSocket upgrade without a request body", http.StatusBadRequest)
		return true
	}
	// Do not expose the live loopback transport as a remote ICE proxy.
	// Use the socket peer, never client-supplied forwarding headers.
	if _, live := source.(*liveWebRTCSource); live {
		host, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil || !net.ParseIP(host).IsLoopback() {
			http.Error(w, "Camera access denied", http.StatusForbidden)
			return true
		}
	}
	if !webRTCWSOriginAllowed(r) {
		http.Error(w, "WebSocket origin denied", http.StatusForbidden)
		return true
	}
	id, err := strconv.ParseInt(rawID, 10, 64)
	if err != nil || id <= 0 {
		http.Error(w, "Invalid camera ID", http.StatusBadRequest)
		return true
	}

	ctx, cancel := context.WithTimeout(r.Context(), webRTCWSAuthTimeout)
	access, ok := s.authorizeWebRTCWS(ctx, r, id)
	if ok {
		ok = source.Authorize(ctx, id, access) == nil && ctx.Err() == nil &&
			(access.Share.ID == 0 || access.Share.ExpiresAt > s.now().Unix())
	}
	cancel()
	if !ok {
		// Python denies access before accepting the socket. Do not expose the
		// credential, backend errors or the existence of an inaccessible camera.
		http.Error(w, "Camera access denied", http.StatusForbidden)
		return true
	}

	upgrader := websocket.Upgrader{
		HandshakeTimeout: webRTCWSWriteTimeout,
		CheckOrigin:      webRTCWSOriginAllowed,
	}
	conn, err := upgrader.Upgrade(webRTCWSWriter{w}, r, http.Header{"Cache-Control": {"private, no-store"}})
	if err == nil {
		defer conn.Close()
		ctx := r.Context()
		if access.Share.ID != 0 {
			var expire context.CancelFunc
			ctx, expire = context.WithTimeout(ctx, time.Unix(access.Share.ExpiresAt, 0).Sub(s.now()))
			defer expire()
		}
		s.runWebRTCWS(ctx, conn, source, id, webRTCWSAnswerTimeout, s.webRTCWatchHook(ctx, id, access))
	}
	return true
}

func (s *server) webRTCWatchHook(ctx context.Context, id int64, access WebRTCAccess) func() {
	recorder, ok := s.sessions.(cameraWatchRecorder)
	if !ok {
		return nil
	}
	// Use only the principal from the verified session. The verified share
	// carries a zero principal: its issuer is not its viewer.
	principal := access.Principal
	return sync.OnceFunc(func() {
		at := s.now()
		// Use the shared bounded, best-effort write without stalling media or
		// signaling, even if the viewer disconnects immediately after a frame.
		go recordDeviceActivity(ctx, "camera watched", recorder.RecordCameraWatched, id, principal, at)
	})
}

func (s *server) authorizeWebRTCWS(ctx context.Context, r *http.Request, id int64) (WebRTCAccess, bool) {
	// The Python endpoint accepts only the token query parameter, with the
	// last value preferred and literal/dash-decoded credential support.
	query, err := url.ParseQuery(r.URL.RawQuery)
	values := query["token"]
	if err != nil || len(values) == 0 || s.sessions == nil {
		return WebRTCAccess{}, false
	}
	raw := values[len(values)-1]
	if raw == "" || len(raw) > 8192 {
		return WebRTCAccess{}, false
	}
	now := s.now()
	p, err := s.authenticateRecordingSession(ctx, r.UserAgent(), raw, true, now)
	if err != nil {
		return WebRTCAccess{}, false
	}
	if p.UserID > 0 {
		return WebRTCAccess{Principal: p}, p.SessionID > 0
	}
	repo, _ := s.sessions.(ShareAccessRepository)
	share, err := s.authConfig.AuthorizeShareAccess(ctx, repo, raw, true,
		store.ShareScope{Type: "stream", DeviceType: "cams", DeviceID: id}, now)
	return WebRTCAccess{Share: share}, err == nil
}

func webRTCWSOriginAllowed(r *http.Request) bool {
	values := r.Header.Values("Origin")
	if len(values) == 0 { // Non-browser clients need not send Origin.
		return true
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	// Compare the serialized origin, including its port. In particular do not
	// derive the expected origin from client-controlled forwarding headers.
	return len(values) == 1 && strings.EqualFold(values[0], scheme+"://"+r.Host)
}

// Gorilla requires a direct Hijack method. Delegate through Unwrap-aware HTTP
// response control so the service's responseWriter need not change.
type webRTCWSWriter struct{ http.ResponseWriter }

func (w webRTCWSWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return http.NewResponseController(w.ResponseWriter).Hijack()
}

func (s *server) runWebRTCWS(parent context.Context, conn *websocket.Conn, source WebRTCSource, id int64, answerTimeout time.Duration, onFirstVideoFrame func()) {
	ctx, cancel := context.WithTimeout(parent, webRTCWSLifetime)
	defer cancel()
	stopClose := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopClose()
	setup, stopSetup := context.WithTimeout(ctx, webRTCWSStartupTimeout)
	defer stopSetup()
	peer, err := source.Open(setup, id, onFirstVideoFrame)
	if peer != nil {
		defer peer.Close()
	}
	if err != nil || peer == nil || setup.Err() != nil {
		webRTCWSFail(conn, websocket.CloseInternalServerErr, "WebRTC peer unavailable")
		return
	}
	// Only authorized peers with actual transport state contribute. Opening
	// a signaling socket or exchanging SDP is not a connection.
	if measured, ok := peer.(interface{ BindConnectionCounter(*atomic.Int64) }); ok {
		measured.BindConnectionCounter(&s.stats.activeWebRTC)
	}
	// Live ownership loss or playout failure must interrupt even an idle
	// signaling read. A peer can terminate before an answer arrives.
	if live, ok := peer.(interface{ Done() <-chan struct{} }); ok {
		go func() {
			select {
			case <-live.Done():
				cancel()
			case <-ctx.Done():
			}
		}()
	}
	offer, err := peer.CreateOffer(setup)
	if err != nil || setup.Err() != nil || offer.Type != webrtcsignal.Offer || offer.SDP == "" {
		webRTCWSFail(conn, websocket.CloseInternalServerErr, "WebRTC offer unavailable")
		return
	}
	stopSetup()
	payload, err := webrtcsignal.Encode(offer)
	if err != nil {
		webRTCWSFail(conn, websocket.CloseInternalServerErr, "WebRTC offer unavailable")
		return
	}
	if conn.SetWriteDeadline(time.Now().Add(webRTCWSWriteTimeout)) != nil || conn.WriteMessage(websocket.TextMessage, payload) != nil {
		return
	}

	// Limit aggregate payload across fragments before ReadMessage buffers it.
	// ICE and control frames must not extend the absolute answer deadline.
	conn.SetReadLimit(webrtcsignal.MaxMessageBytes)
	lifetimeDeadline, _ := ctx.Deadline()
	if conn.SetReadDeadline(time.Now().Add(answerTimeout)) != nil {
		return
	}
	answered := false
	for signals := 0; ; signals++ {
		kind, payload, err := conn.ReadMessage()
		if err != nil {
			var timeout net.Error
			if !answered && ctx.Err() == nil && errors.As(err, &timeout) && timeout.Timeout() {
				webRTCWSFail(conn, websocket.ClosePolicyViolation, "WebRTC answer timed out")
			}
			return // Gorilla handles protocol-level failures, including size limits.
		}
		if kind != websocket.TextMessage {
			webRTCWSFail(conn, websocket.CloseUnsupportedData, "Expected text signaling")
			return
		}
		if signals == webRTCWSMaxSignals {
			webRTCWSFail(conn, websocket.ClosePolicyViolation, "Too many signaling messages")
			return
		}
		msg, err := webrtcsignal.Decode(payload)
		if err != nil || (msg.Type != webrtcsignal.Answer && msg.Type != webrtcsignal.ICECandidate) {
			webRTCWSFail(conn, websocket.ClosePolicyViolation, "Invalid signaling message")
			return
		}
		if msg.Type == webrtcsignal.ICECandidate {
			// As in Python, a rejected candidate need not prevent another
			// candidate (or the answer) from establishing the connection.
			if peer.HandleSignal(msg) != nil && webRTCWSError(conn, "ICE candidate rejected") != nil {
				return
			}
			continue
		}
		if answered || peer.HandleSignal(msg) != nil {
			webRTCWSFail(conn, websocket.ClosePolicyViolation, "Signaling rejected")
			return
		}
		answered = true
		if conn.SetReadDeadline(lifetimeDeadline) != nil {
			return
		}
	}
}

func webRTCWSFail(conn *websocket.Conn, code int, message string) {
	if webRTCWSError(conn, message) == nil {
		_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, message), time.Now().Add(webRTCWSWriteTimeout))
	}
}

func webRTCWSError(conn *websocket.Conn, message string) error {
	// Only server-defined messages may reach the wire. Peer errors may contain
	// SDP, candidate addresses or other details not suitable for publication.
	payload, err := webrtcsignal.Encode(webrtcsignal.Message{Type: webrtcsignal.Error, ErrorText: message})
	if err != nil {
		return err
	}
	if err := conn.SetWriteDeadline(time.Now().Add(webRTCWSWriteTimeout)); err != nil {
		return err
	}
	return conn.WriteMessage(websocket.TextMessage, payload)
}
