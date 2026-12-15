//go:build linux

package httpapi

import (
	"bytes"
	"context"
	"crypto/subtle"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/stagingpipe"
	"github.com/zerolink-m/zerohome-go/internal/media/workerpipe"
	"github.com/zerolink-m/zerohome-go/internal/store"
	"golang.org/x/sys/unix"
)

const (
	cliMediaFD          = 3
	cliMediaClients     = 8
	cliHLSRetain        = 5
	cliStreamLifetime   = 15 * time.Second
	cliHLSWriteLifetime = 5 * time.Second
)

var errCLIMediaFD = errors.New("CLI media requires only the supervisor's anonymous read pipe on fd 3")

// CLIMediaPipe owns one receive-only media bridge. It has no source or
// restart mechanism. The supervisor must establish and verify isolation.
type CLIMediaPipe struct {
	stream                           *fixtureCameraStream
	hls                              *cliHLSSnapshot
	cancel                           context.CancelFunc
	ready                            chan struct{}
	haveFragment, haveHLS, published bool
	done                             chan struct{}
	err                              error // published by closing done
}

type cliReadPipe interface {
	stagingpipe.ReadPipe
	io.Closer
}

// The trusted supervisor must exclusively connect one isolated, source-pinned
// worker to fd 3 for this process lifetime. Neither descriptor checks nor the
// digest authenticate the producer. Keep the credential-derived digest private.
// Wire: ASCII ZHMEDIA1, uint64 camera ID, 32-byte SHA-256, stagingpipe frames.
// All integers big endian. Hash the first 16 bytes followed by address, decimal
// port, path, username and password (each uint64 byte length + exact DB bytes).

type workerPipe struct {
	*os.File
	id          int64
	header      workerpipe.Header
	initialized bool
}

// Read inside Receive so its absolute startup and cancellation deadlines also
// cover a partial header. Raw staging fixtures cannot activate a worker pipe.
func (p *workerPipe) Read(b []byte) (int, error) {
	if !p.initialized {
		if _, err := io.ReadFull(p.File, p.header[:]); err != nil {
			return 0, err
		}
		if !p.header.ValidIdentity(p.id) {
			return 0, errors.New("invalid media worker identity")
		}
		p.initialized = true
	}
	return p.File.Read(b)
}

// StartMediaWorker adopts only the inherited anonymous read end, before DB or
// listener startup. A source change invalidates this generation permanently.
func StartMediaWorker(ctx context.Context, id int64) (*CLIMediaPipe, error) {
	if id <= 0 {
		return nil, errors.New("media worker requires a positive camera ID")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	file, err := adoptCLIMediaPipe()
	if err != nil {
		return nil, err
	}
	return receiveMediaWorker(ctx, id, file), nil
}

func receiveMediaWorker(ctx context.Context, id int64, file *os.File) *CLIMediaPipe {
	p := &workerPipe{File: file, id: id}
	m := receiveCLIMediaPipe(ctx, id, p, stagingpipe.ReceiveOptions{})
	m.bindSource(&p.header, m.cancel)
	return m
}

func (m *CLIMediaPipe) bindSource(header *workerpipe.Header, invalidate func()) {
	m.stream.verifySource = func(src store.CameraStreamSource) bool {
		select {
		case <-m.ready: // publishes the immutable header to HTTP readers
		default:
			return false
		}
		expected, err := workerpipe.EncodeHeader(m.stream.id, src)
		if err != nil || subtle.ConstantTimeCompare(header[:], expected[:]) != 1 {
			invalidate()
			return false
		}
		return m.stream.ctx.Err() == nil
	}
}

// NewWithAccountsAndMediaWorker never accepts an unbound staging runtime.
func NewWithAccountsAndMediaWorker(version string, repo SessionRepository, config AuthConfig, media MediaConfig, runtime *CLIMediaPipe) (http.Handler, error) {
	if runtime == nil || runtime.stream == nil || runtime.stream.verifySource == nil {
		return nil, errors.New("bound media worker required")
	}
	return newWithAccountsAndCLIMediaPipe(version, repo, config, media, runtime)
}

func adoptCLIMediaPipe() (*os.File, error) {
	files, err := adoptMediaPipes(1)
	if err != nil {
		return nil, errCLIMediaFD
	}
	return files[0], nil
}

var errMediaFDs = errors.New("expected only distinct inherited anonymous media read pipes starting at fd 3")

// Audit the complete table before changing flags or registering any pipe
// with Go's poller. Even the directory scan uses only raw descriptors.
func auditMediaPipes(end int) error {
	type identity struct{ dev, ino uint64 }
	seen := make(map[identity]bool)
	for fd := 0; fd < end; fd++ {
		var st unix.Stat_t
		if unix.Fstat(fd, &st) != nil {
			return errMediaFDs
		}
		key := identity{uint64(st.Dev), st.Ino}
		if fd >= cliMediaFD {
			if seen[key] || st.Mode&unix.S_IFMT != unix.S_IFIFO {
				return errMediaFDs
			}
			flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0)
			if err != nil || flags&unix.FD_CLOEXEC != 0 {
				return errMediaFDs
			}
			flags, err = unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
			if err != nil || flags&(unix.O_ACCMODE|unix.O_PATH) != unix.O_RDONLY {
				return errMediaFDs
			}
			link, err := os.Readlink("/proc/self/fd/" + strconv.Itoa(fd))
			if err != nil || link != "pipe:["+strconv.FormatUint(st.Ino, 10)+"]" {
				return errMediaFDs
			}
		}
		seen[key] = true
	}
	dir, err := unix.Open("/proc/self/fd", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return errMediaFDs
	}
	defer unix.Close(dir)
	var buf [4096]byte
	n, err := unix.ReadDirent(dir, buf[:])
	if err != nil || n == 0 {
		return errMediaFDs
	}
	_, _, names := unix.ParseDirent(buf[:n], -1, nil)
	if n, err := unix.ReadDirent(dir, buf[:]); err != nil || n != 0 || len(names) >= 32 {
		return errMediaFDs
	}
	for _, name := range names {
		fd, err := strconv.Atoi(name)
		if err != nil {
			return errMediaFDs
		}
		if fd < end || fd == dir {
			continue
		}
		// Runtime-owned descriptors cannot have survived exec.
		flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0)
		if err != nil || flags&unix.FD_CLOEXEC == 0 {
			return errMediaFDs
		}
	}
	return nil
}

func adoptMediaPipes(count int) ([]*os.File, error) {
	end := cliMediaFD + count
	if err := auditMediaPipes(end); err != nil {
		return nil, err
	}
	files := make([]*os.File, 0, count)
	// After successful audit we own the entire set, including any raw tail.
	success := false
	defer func() {
		if !success {
			for _, f := range files {
				_ = f.Close()
			}
			for fd := cliMediaFD + len(files); fd < end; fd++ {
				_ = unix.Close(fd)
			}
		}
	}()
	for fd := cliMediaFD; fd < end; fd++ {
		if _, err := unix.FcntlInt(uintptr(fd), unix.F_SETFD, unix.FD_CLOEXEC); err != nil || unix.SetNonblock(fd, true) != nil {
			return nil, errMediaFDs
		}
		f := os.NewFile(uintptr(fd), "CLI media pipe")
		files = append(files, f)
		if f.SetReadDeadline(time.Time{}) != nil {
			return nil, errMediaFDs
		}
	}
	success = true
	return files, nil
}

func receiveCLIMediaPipe(parent context.Context, id int64, pipe cliReadPipe, opts stagingpipe.ReceiveOptions) *CLIMediaPipe {
	m := newPipeGeneration(parent, id, make(chan struct{}, cliMediaClients))
	go func() {
		err := stagingpipe.Receive(m.stream.ctx, pipe, opts, m.accept)
		m.invalidate(err)
		_ = pipe.Close()
		if !errors.Is(err, context.Canceled) {
			m.err = err
		}
		close(m.done)
	}()
	return m
}

func newPipeGeneration(parent context.Context, id int64, viewers chan struct{}) *CLIMediaPipe {
	ctx, cancel := context.WithCancel(parent)
	hub := ingest.New(0, 0)
	return &CLIMediaPipe{
		stream: &fixtureCameraStream{id: id, hub: hub, generation: hub.Reset(nil), ctx: ctx, viewers: viewers},
		hls:    &cliHLSSnapshot{id: id, ctx: ctx},
		cancel: cancel, ready: make(chan struct{}), done: make(chan struct{}),
	}
}

// Only the single validated receiver may call accept.
func (m *CLIMediaPipe) accept(rec stagingpipe.Record) error {
	hub := m.stream.hub
	switch rec.Kind {
	case stagingpipe.Init:
		return hub.FeedRemote(m.stream.generation, rec.MP4, nil)
	case stagingpipe.Fragment:
		if err := hub.FeedRemote(m.stream.generation, nil, rec.MP4); err != nil {
			return err
		}
		m.haveFragment = true
	case stagingpipe.HLS:
		m.hls.publish(rec.Snapshot)
		m.haveHLS = true
	}
	if m.haveFragment && m.haveHLS && !m.published {
		close(m.ready)
		m.published = true
	}
	return nil
}

func (m *CLIMediaPipe) invalidate(err error) {
	m.cancel()
	m.hls.clear()
	m.stream.hub.Reset(err)
}

// WaitReady waits for validated init, fragment and HLS data. Canceling this
// wait alone does not close the bridge.
func (m *CLIMediaPipe) WaitReady(ctx context.Context) error {
	select {
	case <-m.ready:
		if m.stream.ctx.Err() == nil {
			return ctx.Err()
		}
	case <-m.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-m.done:
		if m.err != nil {
			return m.err
		}
		return context.Canceled
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Done closes after media has been invalidated and the bridge closed.
func (m *CLIMediaPipe) Done() <-chan struct{} { return m.done }

// Err waits for Done and returns the terminal receive error, or nil on
// intentional context cancellation or Close. EOF is an error in a live run.
func (m *CLIMediaPipe) Err() error { <-m.done; return m.err }

// Close cancels active media readers and closes the bridge. It is idempotent.
func (m *CLIMediaPipe) Close() { m.cancel(); <-m.done }

// cliHLSSnapshot is an immutable byte store as seen by HTTP. Only the single
// validated pipe reader can publish. No I/O happens with the lock held.
type cliHLSSnapshot struct {
	id  int64
	ctx context.Context
	mu  sync.RWMutex

	playlist string
	assets   []stagingpipe.Asset // oldest to newest, at most cliHLSRetain
}

func (s *cliHLSSnapshot) publish(snap *stagingpipe.Snapshot) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Wire order need not match playlist order. Use the validated playlist so
	// the eviction order is chronological. Overlapping assets are immutable.
	for line := range strings.SplitSeq(snap.Playlist, "\n") {
		line = strings.TrimSuffix(line, "\r")
		for _, asset := range snap.Assets {
			if line != asset.Name {
				continue
			}
			found := false
			for _, old := range s.assets {
				found = found || old.Name == asset.Name
			}
			if !found {
				if len(s.assets) == cliHLSRetain {
					copy(s.assets, s.assets[1:])
					s.assets = s.assets[:cliHLSRetain-1]
				}
				s.assets = append(s.assets, asset)
			}
		}
	}
	s.playlist = snap.Playlist
}

func (s *cliHLSSnapshot) clear() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.playlist, s.assets = "", nil
}

func (s *cliHLSSnapshot) check(ctx context.Context, id int64) error {
	if id != s.id {
		return store.ErrCameraNotFound
	}
	if s.ctx.Err() != nil || s.playlist == "" {
		return fs.ErrNotExist
	}
	return ctx.Err()
}

func (s *cliHLSSnapshot) Playlist(ctx context.Context, id int64) (string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.check(ctx, id); err != nil {
		return "", err
	}
	return s.playlist, nil
}

func (s *cliHLSSnapshot) OpenSegment(ctx context.Context, id int64, name string) (localHLSSegment, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.check(ctx, id); err != nil {
		return localHLSSegment{}, err
	}
	for _, asset := range s.assets {
		if asset.Name == name {
			file := &cliHLSSegmentReader{reader: bytes.NewReader(asset.TS), ctx: ctx, lifetime: s.ctx}
			return localHLSSegment{File: file, Size: int64(len(asset.TS))}, nil
		}
	}
	return localHLSSegment{}, fs.ErrNotExist
}

type cliHLSSegmentReader struct {
	reader        *bytes.Reader
	ctx, lifetime context.Context
}

func (r *cliHLSSegmentReader) ReadAt(p []byte, off int64) (int, error) {
	if err := r.lifetime.Err(); err != nil {
		return 0, err
	}
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.ReadAt(p, off)
}

func (r *cliHLSSegmentReader) Close() error { return nil }

func newWithAccountsAndCLIMediaPipe(version string, repo SessionRepository, config AuthConfig, media MediaConfig, runtime *CLIMediaPipe) (http.Handler, error) {
	if runtime == nil || runtime.stream == nil || runtime.hls == nil {
		return nil, errors.New("CLI media pipe runtime is required")
	}
	active := new(atomic.Pointer[CLIMediaPipe])
	active.Store(runtime)
	return newPipeHTTP(version, repo, config, media, cameraPipes{runtime.stream.id: active})
}

// Membership is immutable. Only the owning supervisor publishes into a slot.
type cameraPipes map[int64]*atomic.Pointer[CLIMediaPipe]

func newPipeHTTP(version string, repo SessionRepository, config AuthConfig, media MediaConfig, pipes cameraPipes) (http.Handler, error) {
	if _, ok := repo.(cameraStreamRepository); !ok {
		return nil, errors.New("CLI media requires a camera stream repository")
	}
	if media != (MediaConfig{}) || config.WebRTCICEEnabled || config.TrustProxyRealIP {
		return nil, errors.New("CLI media cannot be combined with other media or proxy opt-ins")
	}
	s, err := newServerWithAccountsAndMedia(version, repo, config, media)
	if err != nil {
		return nil, err
	}
	// Enable routes without making any camera the fallback. Gaps and unknown
	// IDs still pass through the same authentication and rate buckets.
	gap := newPipeGeneration(context.Background(), 0, nil)
	gap.cancel()
	gap.stream.verifySource = func(store.CameraStreamSource) bool { return false }
	s.fixtureCameraStream = gap.stream
	s.localHLS = gap.hls
	h := &cliMediaHTTP{server: s, pipes: pipes, gap: gap, hlsClients: make(chan struct{}, cliMediaClients), streamLifetime: cliStreamLifetime}
	if err := s.api.Action(http.MethodGet, clientConfigStreamsPath, s.withMetadata(h.supportedStreams)); err != nil {
		return nil, err
	}
	s.clientSupportedStreams = true
	return h, nil
}

func (h *cliMediaHTTP) current(id int64) *CLIMediaPipe {
	if slot := h.pipes[id]; slot != nil {
		if m := slot.Load(); m != nil && m.stream.id == id {
			return m
		}
	}
	return h.gap
}

func (h *cliMediaHTTP) supportedStreams(*cursedapi.Context) (any, error) {
	streams := []cursedapi.Record{}
	for id := range h.pipes {
		m := h.current(id)
		select {
		case <-m.ready:
			if m.stream.ctx.Err() != nil {
				continue
			}
			// Python 2d9667f, app/routers/config.py. The unchanged frontend
			// uses Bearer for fMP4 but query auth for HLS, which this CLI rejects.
			streams = append(streams, cursedapi.Record{
				"format": "fmp4", "enabled": true, "readonly": true,
				"name": "Fragmented MP4", "description": "Low latency streaming via HTTP",
				"latency": "2-5s", "endpoint": "/v1/cams/{id}/stream", "mime_type": "video/mp4",
				"features": []string{"low_latency", "seek", "pause"},
			})
		default:
			continue
		}
		break
	}
	return cursedapi.Result{
		Headers: http.Header{"Cache-Control": {"private, no-store"}},
		Data:    cursedapi.Record{"streams": streams},
	}, nil
}

type cliMediaHTTP struct {
	server         *server
	pipes          cameraPipes
	gap            *CLIMediaPipe
	hlsClients     chan struct{}
	streamLifetime time.Duration
}

func (h *cliMediaHTTP) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path, camera := strings.CutPrefix(r.URL.Path, "/v1/cams/")
	id, suffix, resource := strings.Cut(path, "/")
	hlsRequest := strings.HasPrefix(suffix, "hls/")
	if r.Method != http.MethodGet || !camera || !resource || id == "" || (!hlsRequest && suffix != "stream") {
		h.server.ServeHTTP(w, r)
		return
	}

	w.Header().Set("Cache-Control", "private, no-store")
	duration := h.streamLifetime
	if hlsRequest {
		duration = cliHLSWriteLifetime
	}
	deadline := time.Now().Add(duration)
	writer := &cliMediaWriter{ResponseWriter: w, limit: deadline}
	if err := writer.SetWriteDeadline(deadline); err != nil {
		http.Error(w, "Media unavailable", http.StatusServiceUnavailable)
		return
	}
	ctx, cancel := context.WithDeadline(r.Context(), deadline)
	defer cancel()
	runtime := h.gap
	if cameraID, err := strconv.ParseInt(id, 10, 64); err == nil && cameraID > 0 && strconv.FormatInt(cameraID, 10) == id && r.URL.EscapedPath() == r.URL.Path {
		runtime = h.current(cameraID)
	}
	ctx = context.WithValue(ctx, mediaReadKey{}, mediaRead{runtime.stream, runtime.hls})
	lifetime := runtime.stream.ctx
	if lifetime.Err() == nil {
		// Cancel in-flight DB work and fMP4 reads, including queued replay.
		// Requests arriving after failure still go through normal authorization.
		stop := context.AfterFunc(lifetime, cancel)
		defer stop()
	}
	writer.mediaContext = ctx
	writer.lifetime = lifetime
	r = r.WithContext(ctx)
	if hlsRequest {
		if r.URL.EscapedPath() != r.URL.Path || strings.ContainsAny(suffix, "\\?#") {
			http.NotFound(w, r)
			return
		}
		select {
		case h.hlsClients <- struct{}{}:
			defer func() { <-h.hlsClients }()
		default:
			http.Error(w, "HLS unavailable", http.StatusServiceUnavailable)
			return
		}
		// The regular handler also accepts query sessions and signed JWT
		// shares. Do not pass either into it in this mode. Opaque session
		// tokens cannot be JWTs (the alphabets are disjoint at '.').
		u := *r.URL
		u.RawQuery, u.ForceQuery = "", false
		r.URL = &u
		token, err := h.server.extractBearer(r)
		if err != nil || len(token) != 43 || strings.Trim(token, "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_") != "" {
			r.Header = r.Header.Clone()
			r.Header.Del("Authorization")
		}
	}
	h.server.ServeHTTP(writer, r)
	if writer.status == 0 && (ctx.Err() != nil || lifetime.Err() != nil) {
		http.Error(writer, "Media unavailable", http.StatusServiceUnavailable)
	}
}

// cliMediaWriter enforces an absolute write cap even when the stream handler
// resets its usual rolling write deadline. Never append an error after media
// has committed. An already in-flight network write retains its bounded deadline.
type cliMediaWriter struct {
	http.ResponseWriter
	limit                  time.Time
	mediaContext, lifetime context.Context
	status                 int
	media, blocked         bool
}

func (w *cliMediaWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *cliMediaWriter) SetWriteDeadline(t time.Time) error {
	if t.IsZero() || w.limit.Before(t) {
		t = w.limit
	}
	return http.NewResponseController(w.ResponseWriter).SetWriteDeadline(t)
}

func (w *cliMediaWriter) WriteHeader(status int) {
	if w.status != 0 {
		return
	}
	w.status = status
	w.media = status == http.StatusOK || status == http.StatusPartialContent || status == http.StatusNotModified
	if w.media && (w.mediaContext.Err() != nil || w.lifetime.Err() != nil) {
		w.blocked = true
		for _, name := range []string{"Content-Length", "Content-Range", "Accept-Ranges", "Cursed-Code", "ETag", "Last-Modified", "X-Accel-Buffering"} {
			w.Header().Del(name)
		}
		http.Error(w.ResponseWriter, "Media unavailable", http.StatusServiceUnavailable)
		return
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *cliMediaWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	if w.blocked || w.media && (w.mediaContext.Err() != nil || w.lifetime.Err() != nil) {
		return 0, context.Canceled
	}
	return w.ResponseWriter.Write(p)
}
