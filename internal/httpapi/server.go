// Package httpapi provides ZeroHome's HTTP compatibility layer.
package httpapi

import (
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/cursedapi-go/protocol"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/motionstore"
)

const (
	APIVersion      = "v1"
	CursedVersion   = "1.2"
	BaselineVersion = "5.5.2"
)

// These discovery schemas come from the pinned Python compatibility baseline.
//
//go:embed schema/health.json
var healthSchema json.RawMessage

//go:embed schema/version.json
var versionSchema json.RawMessage

const serviceSchemaPrefix = "/v1/_cursed/schema"

func serviceSchema(path string) json.RawMessage {
	switch path {
	case "/v1/health":
		return healthSchema
	case "/v1/version":
		return versionSchema
	default:
		return nil
	}
}

type requestKey struct{}
type requestInfo struct {
	id        string
	start     time.Time
	overrides http.Header
}

func metadata(r *http.Request, now time.Time) map[string]any {
	info := r.Context().Value(requestKey{}).(requestInfo)
	return map[string]any{
		"request_id": info.id, "generated_at": now.Unix(),
		"duration":       float64(now.Sub(info.start).Round(time.Microsecond)) / float64(time.Second),
		"cursed_version": CursedVersion,
	}
}

func requestID() string {
	var b [16]byte
	rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}

type server struct {
	api                        *cursedapi.API
	now                        func() time.Time
	limit                      pointLimiter
	sessionReadLimit           pointLimiter
	userWriteLimit             pointLimiter
	runtimeReadLimit           pointLimiter
	runtimeWriteLimit          pointLimiter
	nodeReadLimit              pointLimiter
	nodeWriteLimit             pointLimiter
	cameraReadLimit            pointLimiter
	cameraWriteLimit           pointLimiter
	cameraStreamLimit          pointLimiter
	streamManager              *ingest.Manager
	fixtureCameraStream        *fixtureCameraStream
	cameraSnapshot             *cameraSnapshotService
	clientSupportedStreams     bool
	fixturePTZ                 *ptzFixture
	fixtureTuya                *tuyaFixture
	fixtureUfanetHLS           *ufanetHLSFixture
	localHLS                   localHLSService
	hlsWatchEpisodes           hlsWatchEpisodes
	webRTCSource               WebRTCSource
	recordingRoot              string
	recordingReaders           *RecordingReaders
	retentionPreview           *retentionPreviewHandler
	recordingFileLimit         pointLimiter
	recordingSnapshotLimit     pointLimiter
	recordingSnapshotSlots     chan struct{}
	webrtcICELimit             pointLimiter
	switchReadLimit            pointLimiter
	switchStateReadLimit       pointLimiter
	switchWriteLimit           pointLimiter
	switchControl              *switchControl
	connectionReadLimit        pointLimiter
	connectionWriteLimit       pointLimiter
	personalizationReadLimit   pointLimiter
	personalizationWriteLimit  pointLimiter
	pushSettingsReadLimit      pointLimiter
	pushSettingsWriteLimit     pointLimiter
	invitationReadLimit        pointLimiter
	invitationWriteLimit       pointLimiter
	shareReadLimit             pointLimiter
	shareWriteLimit            pointLimiter
	clusterReadLimit           pointLimiter
	assignmentReadLimit        pointLimiter
	statsLimit                 pointLimiter
	motionDeleteLimit          pointLimiter
	motionReadLimit            pointLimiter
	motionPhotoStore           MotionPhotoReader
	motionPhotoLegacyStore     *motionstore.Local
	motionPhotoLimit           pointLimiter
	stats                      statsCollector
	allowQuiescentCameraDelete bool
	allowQuiescentUserDelete   bool
	allowQuiescentSwitchDelete bool
	sessions                   SessionRepository
	authConfig                 AuthConfig
	authRoutes                 map[string]struct{}
	publicOperations           []publicOperation
	publicDocs                 map[string]publicDocument

	allowQuiescentConnectionDelete  bool
	allowQuiescentMotionEventDelete bool
	enableCameraMotionControl       bool
}

// New constructs the Go service for the currently supported routes.
func New(version string) (http.Handler, error) {
	return ordinaryServer(newServer(version, time.Now, nil))
}

// NewWithSessions additionally enables the database-backed session list.
func NewWithSessions(version string, repo SessionRepository) (http.Handler, error) {
	return ordinaryServer(newServer(version, time.Now, repo))
}

// NewWithAccounts enables session and account routes against the same database.
func NewWithAccounts(version string, repo SessionRepository, config AuthConfig) (http.Handler, error) {
	return NewWithAccountsAndMedia(version, repo, config, MediaConfig{})
}

// NewWithAccountsAndMedia enables ordinary-mode media and database opt-ins.
func NewWithAccountsAndMedia(version string, repo SessionRepository, config AuthConfig, media MediaConfig) (http.Handler, error) {
	s, err := newAccountServer(version, repo, config, media)
	if err != nil {
		return nil, err
	}
	if cfg := media.RetentionPreview; cfg != nil {
		preview, ok := repo.(retentionPreviewRepository)
		if !ok || s.recordingReaders == nil || cfg.MaxAge <= 0 || cfg.External == nil {
			return nil, fmt.Errorf("recording retention preview requires repository, root, positive age and external activity source")
		}
		s.retentionPreview = &retentionPreviewHandler{repo: preview, maxAge: cfg.MaxAge, source: s.recordingReaders.ActivitySource(cfg.External)}
	}
	// Staging and isolated media constructors must not inherit ordinary motion opt-ins.
	s.enableCameraMotionControl = media.EnableCameraMotionControl
	s.allowQuiescentMotionEventDelete = media.AllowQuiescentMotionEventDelete
	s.motionPhotoStore = media.MotionPhotoStore
	s.motionPhotoLegacyStore = media.MotionPhotoLegacyStore
	return ordinaryServer(s, nil)
}

func newServerWithAccountsAndMedia(version string, repo SessionRepository, config AuthConfig, media MediaConfig) (*server, error) {
	if media.RetentionPreview != nil {
		return nil, fmt.Errorf("recording retention preview requires ordinary mode")
	}
	if media.EnableCameraMotionControl {
		return nil, fmt.Errorf("camera motion control requires ordinary mode")
	}
	return newAccountServer(version, repo, config, media)
}

func newAccountServer(version string, repo SessionRepository, config AuthConfig, media MediaConfig) (*server, error) {
	media, err := media.Resolve()
	if err != nil {
		return nil, err
	}
	s, err := newServer(version, time.Now, repo)
	if err != nil {
		return nil, err
	}
	accounts, ok := repo.(accountRepository)
	if !ok {
		return nil, fmt.Errorf("account routes require an account repository")
	}
	switch config.algorithm() {
	case "HS256", "HS384", "HS512":
	default:
		return nil, fmt.Errorf("unsupported legacy session JWT algorithm")
	}
	s.authConfig = config
	s.recordingRoot = media.RecordingRoot
	s.recordingReaders = media.RecordingReaders
	s.allowQuiescentCameraDelete = media.AllowQuiescentCameraDelete
	s.allowQuiescentUserDelete = media.AllowQuiescentUserDelete
	s.allowQuiescentSwitchDelete = media.AllowQuiescentSwitchDelete
	s.allowQuiescentConnectionDelete = media.AllowQuiescentConnectionDelete
	if err := s.registerAuth(accounts); err != nil {
		return nil, err
	}
	return s, nil
}

func newServer(version string, now func() time.Time, repo SessionRepository) (*server, error) {
	if version == "" {
		version = BaselineVersion
	}
	api, err := cursedapi.New(CursedVersion)
	if err != nil {
		return nil, err
	}
	s := &server{api: api, now: now, sessions: repo, recordingSnapshotSlots: make(chan struct{}, 4)}
	s.stats.started = now()
	if err := s.registerClientConfig(version); err != nil {
		return nil, err
	}
	if err := s.registerInvitationWriteCodes(); err != nil {
		return nil, err
	}
	if _, err := s.api.Profile.Register("TUYA_LOCAL_NOT_ALLOWED", "385", "Local Tuya control is not allowed for this device.", http.StatusForbidden); err != nil {
		return nil, err
	}
	if _, err := s.api.Profile.Register("CONNECTION_DISABLED", "398", "The connection is disabled.", http.StatusBadRequest); err != nil {
		return nil, err
	}
	if err := s.registerCameraPatchCodes(); err != nil {
		return nil, err
	}
	health := func(*cursedapi.Context) (any, error) { return cursedapi.Record{"status": "ok"}, nil }
	versionAction := func(*cursedapi.Context) (any, error) {
		return cursedapi.Record{"version": cursedapi.Record{
			"api": APIVersion, "supported": []string{APIVersion}, "cursed": CursedVersion, "app": version,
		}}, nil
	}
	for _, rt := range []struct {
		path    string
		handler cursedapi.Handler
	}{{"/v1/health", health}, {"/v1/version", versionAction}} {
		if err := api.Action(http.MethodGet, rt.path, s.withMetadata(rt.handler)); err != nil {
			return nil, err
		}
		s.publicOperations = append(s.publicOperations, publicOperation{path: rt.path, method: http.MethodGet})
		if err := api.Action(http.MethodOptions, rt.path, s.withMetadata(serviceOptions)); err != nil {
			return nil, err
		}
		if err := api.Action(http.MethodGet, serviceSchemaPrefix+rt.path, s.withMetadata(func(c *cursedapi.Context) (any, error) {
			return cursedapi.Result{Headers: http.Header{"Cache-Control": {"private, no-store"}}, Data: serviceSchema(rt.path)}, nil
		})); err != nil {
			return nil, err
		}
	}
	if repo != nil {
		if _, ok := repo.(connectionReadRepository); ok {
			if err := s.registerConnectionDiscovery(); err != nil {
				return nil, err
			}
		}
		if _, ok := repo.(switchReadRepository); ok {
			if err := s.registerReadDiscovery("/v1/switches", "", s.switchDiscoveryOperation(false), nil); err != nil {
				return nil, err
			}
		}
		if _, ok := repo.(switchItemRepository); ok {
			if err := s.registerReadDiscovery("/v1/switches/{switch_id}", "switch_id", s.switchDiscoveryOperation(true), s.checkSwitchDiscovery); err != nil {
				return nil, err
			}
		}
		if _, ok := repo.(cameraReadRepository); ok {
			if err := s.registerReadDiscovery("/v1/cams", "", s.cameraDiscoveryOperation(false), nil); err != nil {
				return nil, err
			}
			if err := s.registerReadDiscovery("/v1/cams/{id}", "id", s.cameraDiscoveryOperation(true), s.checkCameraDiscovery); err != nil {
				return nil, err
			}
		}
		if _, ok := repo.(motionReadRepository); ok {
			if err := s.registerMotionDiscovery(); err != nil {
				return nil, err
			}
		}
		if err := s.registerStatsDiscovery(); err != nil {
			return nil, err
		}
		if err := api.Action(http.MethodGet, sessionListPath, s.withMetadata(s.listSessions)); err != nil {
			return nil, err
		}
		if err := api.Action(http.MethodOptions, sessionListPath, s.withMetadata(s.sessionDiscovery)); err != nil {
			return nil, err
		}
		if err := api.Action(http.MethodGet, serviceSchemaPrefix+sessionListPath, s.withMetadata(s.sessionDiscovery)); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *server) withMetadata(handler cursedapi.Handler) cursedapi.Handler {
	return func(c *cursedapi.Context) (any, error) {
		defer func() { c.Metadata = metadata(c.Request, s.now()) }()
		return handler(c)
	}
}

func serviceOptions(c *cursedapi.Context) (any, error) {
	return simpleOptions(c.Request, []string{http.MethodGet, http.MethodOptions}, "off", true), nil
}

func simpleOptions(r *http.Request, methods []string, auth string, showSchema bool, functions ...string) cursedapi.Result {
	h := http.Header{}
	h.Set("Allow", strings.Join(methods, ", "))
	h.Set("Cache-Control", "private, no-store")
	if len(functions) == 0 {
		functions = []string{}
		h.Set("Cursed-Supported-Functions", "none")
	} else {
		h.Set("Cursed-Supported-Functions", strings.Join(functions, ","))
	}
	h.Set("Cursed-Auth", auth)
	if showSchema {
		h.Set("Cursed-Schema-Url", schemaURL(r))
	}
	for _, name := range []string{"Bulk", "Cache", "Max-Bulk", "Paging", "Search", "Streaming"} {
		h.Set("Cursed-"+name, "off")
	}
	return cursedapi.Result{Headers: h, Data: cursedapi.Record{"endpoint": cursedapi.Record{
		"path": r.URL.Path, "methods": methods, "supported_functions": functions,
	}}}
}

func schemaURL(r *http.Request) string {
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	return scheme + "://" + r.Host + serviceSchemaPrefix + r.URL.EscapedPath()
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := s.now()
	info := requestInfo{id: requestID(), start: start, overrides: make(http.Header)}
	r = r.WithContext(context.WithValue(r.Context(), requestKey{}, info))
	w = &responseWriter{ResponseWriter: w, info: info, now: s.now, onHeader: func(status int, elapsed time.Duration) {
		s.stats.record(r.Method, statsRoute(r.URL.Path), status, elapsed)
	}}
	remaining, retry := s.limit.take(s.clientIP(r), start, capacity, refillPerSecond)
	writeLimitHeaders(w.Header(), start, remaining, retry, capacity, refillPerSecond)
	if retry > 0 {
		s.writeError(w, r, s.api.Profile.ByNumber("314"), "Слишком много запросов, попробуйте позже")
		return
	}
	if doc, ok := s.publicDocs[r.URL.Path]; ok {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			s.writeError(w, r, s.api.Profile.ByNumber("226"), "Method Not Allowed")
			return
		}
		if r.URL.Path == "/v1/docs" {
			w.Header().Set("Content-Security-Policy", "default-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'")
			w.Header().Set("Referrer-Policy", "no-referrer")
		}
		w.Header().Set("Content-Type", doc.contentType)
		w.Header().Set("X-Content-Type-Options", "nosniff")
		_, _ = w.Write(doc.body)
		return
	}
	switch r.URL.Path {
	case "/v1/health", "/v1/version":
		if r.Method == http.MethodGet || r.Method == http.MethodOptions {
			s.api.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Allow", "GET, OPTIONS")
		s.writeError(w, r, s.api.Profile.ByNumber("226"), "Method Not Allowed")
	case serviceSchemaPrefix + "/v1/health", serviceSchemaPrefix + "/v1/version":
		if r.Method == http.MethodGet {
			s.api.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Allow", "GET, OPTIONS")
		s.writeError(w, r, s.api.Profile.ByNumber("226"), "Method Not Allowed")
	default:
		if s.serveClientConfig(w, r) || s.serveAuth(w, r) ||
			s.serveSessionItems(w, r) || s.serveSessions(w, r) ||
			s.serveRuntimePatch(w, r) || s.serveRuntimeRead(w, r) || s.serveNodePatch(w, r) || s.serveNodeRead(w, r) ||
			s.enableCameraMotionControl && s.serveCameraMotionControl(w, r) ||
			s.retentionPreview != nil && s.serveRetentionPreview(w, r) ||
			s.allowQuiescentMotionEventDelete && s.serveMotionEventDelete(w, r) ||
			s.serveMotionPhoto(w, r) || s.serveMotionRead(w, r) || s.serveRecordingSnapshot(w, r) || s.serveRecordingFile(w, r) || s.serveRecordingRead(w, r) || s.serveCameraSnapshot(w, r) || s.serveCameraStream(w, r) || s.serveUfanetHLSFixture(w, r, s.fixtureUfanetHLS) || s.serveLocalHLS(w, r) || s.serveWebRTCWS(w, r, s.webRTCSource) ||
			s.servePTZFixture(w, r, s.fixturePTZ) || s.serveTuyaFixture(w, r, s.fixtureTuya) || s.serveCameraCreate(w, r) || s.serveCameraPatch(w, r) ||
			s.allowQuiescentCameraDelete && s.serveCameraDelete(w, r) || s.serveCameraRead(w, r) ||
			s.allowQuiescentSwitchDelete && s.serveSwitchDelete(w, r) || s.serveSwitchWrite(w, r) || s.serveSwitchRead(w, r) ||
			s.allowQuiescentConnectionDelete && s.serveConnectionDelete(w, r) ||
			s.serveConnectionSync(w, r) || s.serveConnectionCreate(w, r) || s.serveConnectionPatch(w, r, &s.connectionWriteLimit) || s.serveConnectionRead(w, r) ||
			s.servePushSettings(w, r) || s.servePersonalization(w, r) ||
			s.serveInvitationBulkCreate(w, r) || s.serveInvitationBulkDelete(w, r) || s.serveInvitationWrite(w, r) ||
			s.serveInvitationRead(w, r) || s.serveShares(w, r) || s.serveClusterRead(w, r) || s.serveStats(w, r) ||
			s.authConfig.WebRTCICEEnabled && s.serveWebRTCICE(w, r) ||
			s.serveUserList(w, r) || s.serveUserCreate(w, r) || s.serveUserPatch(w, r) || s.allowQuiescentUserDelete && s.serveUserDelete(w, r) || s.serveUserRead(w, r) {
			return
		}
		detail := "Not Found"
		if r.Method == http.MethodOptions {
			detail = "Route not found"
		}
		s.writeError(w, r, s.api.Profile.ByNumber("217"), detail)
	}
}

// Report only fixed route names. Dynamic paths may carry credentials or IDs.
func statsRoute(path string) string {
	if _, ok := statsSection(path); ok {
		return path
	}
	switch path {
	case "/v1/health", "/v1/version", "/v1/users", "/v1/cams", "/v1/switches", "/v1/connections", "/v1/invitations", "/v1/sharings", "/v1/favorites", "/v1/tile-layout", "/v1/cluster", "/v1/assignments":
		return path
	default:
		return "unmatched"
	}
}

func (s *server) writeError(w http.ResponseWriter, r *http.Request, code protocol.Code, detail string) {
	body, err := json.Marshal(cursedapi.Record{
		"code": code.Number, "code_detail": code.Detail,
		"metadata": metadata(r, s.now()), "error": cursedapi.Record{"error": detail}, "data": cursedapi.Record{},
	})
	if err != nil {
		http.Error(w, "Internal server error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	if r.Method == http.MethodHead {
		w.Header().Set("Cursed-Code", code.Number)
	}
	w.WriteHeader(code.HTTPStatus)
	if r.Method != http.MethodHead {
		_, _ = w.Write(body)
	}
}

func peerIP(r *http.Request) string {
	if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		return host
	}
	return r.RemoteAddr
}

var proxyPeers = []netip.Prefix{
	netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("172.16.0.0/12"),
	netip.MustParsePrefix("192.168.0.0/16"), netip.MustParsePrefix("127.0.0.0/8"),
	netip.MustParsePrefix("169.254.0.0/16"), netip.MustParsePrefix("::1/128"),
	netip.MustParsePrefix("fc00::/7"), netip.MustParsePrefix("fe80::/10"),
}

func (s *server) clientIP(r *http.Request) string {
	peer := peerIP(r)
	if !s.authConfig.TrustProxyRealIP {
		return peer
	}
	addr, err := netip.ParseAddr(peer)
	if err != nil {
		return peer
	}
	for _, prefix := range proxyPeers {
		if prefix.Contains(addr.WithZone("")) {
			if real, err := netip.ParseAddr(r.Header.Get("X-Real-IP")); err == nil && real.Zone() == "" {
				return real.Unmap().String()
			}
			break
		}
	}
	return peer
}

type responseWriter struct {
	http.ResponseWriter
	info     requestInfo
	now      func() time.Time
	status   int
	onHeader func(int, time.Duration)
}

func (w *responseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *responseWriter) WriteHeader(status int) {
	if w.status != 0 {
		return
	}
	w.status = status
	h := w.Header()
	for name, values := range w.info.overrides {
		h[name] = values
	}
	if status == http.StatusUnauthorized && h.Get("WWW-Authenticate") == "" {
		h.Set("WWW-Authenticate", "Bearer")
	}
	h.Set("Cursed-Version", CursedVersion)
	h.Set("Cursed-Request-Id", w.info.id)
	elapsed := w.now().Sub(w.info.start)
	h.Set("Cursed-Duration", fmt.Sprintf("%.3f", elapsed.Seconds()))
	if w.onHeader != nil {
		w.onHeader(status, elapsed)
	}
	if h.Get("Cache-Control") == "" {
		h.Set("Cache-Control", "no-store, no-cache, must-revalidate, max-age=0")
		h.Set("Pragma", "no-cache")
		h.Set("Expires", "0")
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *responseWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(p)
}
