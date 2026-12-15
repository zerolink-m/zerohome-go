package httpapi

import (
	"container/list"
	"context"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/media/rangehttp"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// localHLSService is called only after current access has been checked. It
// must return already-managed local media for that camera ID, never provision
// a stream or fetch remote media. Return store.ErrCameraNotFound if the ID is
// not a locally managed camera and fs.ErrNotExist for a missing asset.
// Playlists must be credential-free local media playlists, not master playlists.
type localHLSService interface {
	Playlist(context.Context, int64) (string, error)
	OpenSegment(context.Context, int64, string) (localHLSSegment, error)
}

type localHLSSegment struct {
	// A successful open transfers ownership of File to the HTTP adapter.
	File interface {
		io.ReaderAt
		io.Closer
	}
	Size         int64
	ETag         string
	LastModified time.Time
}

func (s *server) serveLocalHLS(w http.ResponseWriter, r *http.Request) bool {
	if s.localHLS == nil || r.Method != http.MethodGet {
		return false
	}
	path, ok := strings.CutPrefix(r.URL.Path, "/v1/cams/")
	if !ok {
		return false
	}
	rawID, asset, ok := strings.Cut(path, "/hls/")
	if !ok || rawID == "" || asset == "" || strings.ContainsRune(rawID, '/') || strings.ContainsRune(asset, '/') {
		return false
	}

	// Unlike Python's public segment TTL, never let a shared cache bypass
	// current camera or share access checks, including on range responses.
	h := w.Header()
	h.Set("Cache-Control", "private, no-store")
	h.Set("Pragma", "no-cache")
	h.Set("Expires", "0")

	paths := cursedapi.Record{}
	id := parseItemPathInt(paths, "id", rawID)
	if len(paths) != 0 {
		s.writeSessionItems(w, r, cursedapi.Result{}, s.sessionError("269", "Request validation failed", cursedapi.Record{"path": paths}))
		return true
	}
	raw, query := recordingCredential(r) // Nonempty Bearer takes precedence; otherwise use the last query token.
	principal, shareID, err := s.authorizeHLSSegmentViewer(r, id, raw, query)
	if err != nil {
		s.writeSessionItems(w, r, cursedapi.Result{}, err)
		return true
	}
	playlist := asset == "playlist.m3u8"
	media := s.requestMedia(r)
	fixture := media.stream
	if fixture != nil && id != fixture.id {
		s.writeLocalHLSError(w, r, playlist, store.ErrCameraNotFound)
		return true
	}
	if !playlist && !validLocalHLSSegment(asset) {
		s.writeError(w, r, s.api.Profile.ByNumber("219"), "Segment not found")
		return true
	}
	if fixture != nil && fixture.verifySource != nil && principal.UserID <= 0 {
		s.writeLocalHLSError(w, r, playlist, store.ErrCameraNotFound)
		return true
	}
	if principal.UserID > 0 {
		repo, ok := s.sessions.(cameraStreamRepository)
		if !ok {
			s.writeLocalHLSError(w, r, false, store.ErrNoDB)
			return true
		}
		fields, err := repo.ReadCameraStreamSource(r.Context(), principal, id)
		if err == nil && fixture != nil && fixture.verifySource != nil && !fixture.verifySource(fields) {
			err = store.ErrCameraNotFound
		}
		if err != nil {
			s.writeLocalHLSError(w, r, playlist, err)
			return true
		}
	}

	if playlist {
		body, err := media.hls.Playlist(r.Context(), id)
		if err != nil || body == "" {
			if err == nil {
				err = fs.ErrNotExist
			}
			s.writeLocalHLSError(w, r, true, err)
			return true
		}
		// A query token ignored in favor of a header was not validated and
		// must not be copied into the playlist.
		if query {
			body = localHLSPlaylistWithToken(body, raw)
		}
		h.Set("Content-Type", "application/vnd.apple.mpegurl")
		h.Set("Content-Length", strconv.Itoa(len(body)))
		h.Set("Cursed-Code", "017")
		_, _ = io.WriteString(w, body)
		return true
	}

	segment, err := media.hls.OpenSegment(r.Context(), id, asset)
	if err != nil {
		s.writeLocalHLSError(w, r, false, err)
		return true
	}
	if segment.File != nil {
		defer segment.File.Close()
	}
	if segment.File == nil || segment.Size < 0 {
		s.writeLocalHLSError(w, r, false, nil)
		return true
	}
	rep := rangehttp.Representation{Size: segment.Size, ContentType: "video/mp2t", ETag: segment.ETag}
	if !segment.LastModified.IsZero() {
		rep.LastModified = segment.LastModified.UTC().Format(http.TimeFormat)
	}
	h.Set("Cursed-Code", "017") // Starlette's raw 400/416 retain the streaming code, too.
	send := hlsSegmentWriter{ResponseWriter: w}
	if err := rangehttp.Serve(&send, r, segment.File, rep); err != nil {
		// Never append a JSON envelope after a short read or client disconnect.
		if rw, ok := w.(*responseWriter); ok && rw.status == 0 {
			h.Del("Cursed-Code")
			s.writeLocalHLSError(w, r, false, err)
		}
	} else if segment.Size > 0 && (send.status == http.StatusOK || send.status == http.StatusPartialContent) {
		// A fully delivered 206 counts; a truncated 200 or 206 never does.
		s.finishHLSLiveSegment(w, r, id, principal, shareID)
	}
	return true
}

// The range adapter can return nil for an error response, and multipart
// framing writes don't detect writers returning a short count with nil error.
type hlsSegmentWriter struct {
	http.ResponseWriter
	status int
}

func (w *hlsSegmentWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *hlsSegmentWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	return n, err
}

func (s *server) authorizeLocalHLSCredential(r *http.Request, id int64, raw string, query bool) (store.Principal, error) {
	principal, _, err := s.authorizeHLSSegmentViewer(r, id, raw, query)
	return principal, err
}

func (s *server) authorizeHLSSegmentViewer(r *http.Request, id int64, raw string, query bool) (store.Principal, int64, error) {
	if raw == "" {
		return store.Principal{}, 0, s.sessionError("177", "Токен отсутствует", nil)
	}
	if s.sessions == nil {
		return store.Principal{}, 0, s.sessionFailure("authorize local HLS")
	}
	now := s.now()
	p, err := s.authenticateRecordingSession(r.Context(), r.UserAgent(), raw, query, now)
	if err != nil || p.UserID > 0 {
		return p, 0, err
	}
	repo, _ := s.sessions.(ShareAccessRepository)
	scope := store.ShareScope{Type: "stream", DeviceType: "cams", DeviceID: id}
	share, err := s.authConfig.AuthorizeShareAccess(r.Context(), repo, raw, query, scope, now)
	switch {
	case err == nil:
		return p, share.ID, nil
	case errors.Is(err, ErrShareTokenInvalid):
		err = s.sessionError("167", "Токен невалиден или отозван", nil)
	case errors.Is(err, ErrShareTokenExpired):
		err = s.sessionError("170", "Токен истёк", nil)
	case errors.Is(err, ErrShareScopeMismatch):
		err = s.sessionError("167", "Токен доступа не подходит для этого ресурса", nil)
	case errors.Is(err, store.ErrShareNotFound), errors.Is(err, store.ErrShareInvalidScope):
		err = s.sessionError("167", "Ссылка доступа отозвана или невалидна", nil)
	default:
		err = s.sessionFailure("check local HLS share")
	}
	return store.Principal{}, 0, err
}

// Match the pinned Python live-segment callback: only the first successful
// delivery after 30 seconds of inactivity for a camera and viewer is recorded.
// Session and share IDs are separate namespaces. Neither a client credential
// nor a provider descriptor enters the cache.
const (
	hlsWatchIdle       = 30 * time.Second
	hlsWatchMaxViewers = 4096
)

type hlsWatchKey struct {
	cameraID, viewerID int64
	share              bool
}

type hlsWatchEntry struct {
	key   hlsWatchKey
	at    time.Time
	stamp uint64
	retry bool // Activity persistence failed, but the segment was delivered.
}

type hlsWatchEpisodes struct {
	mu      sync.Mutex
	lru     list.List // Oldest delivery first.
	viewers map[hlsWatchKey]*list.Element
	stamp   uint64
}

// Expire on reads too: a quiet process may receive no further deliveries.
func (e *hlsWatchEpisodes) count(now time.Time) int64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.expireLocked(now)
	return int64(len(e.viewers))
}

func (e *hlsWatchEpisodes) expireLocked(now time.Time) {
	for front := e.lru.Front(); front != nil && now.Sub(front.Value.(hlsWatchEntry).at) >= hlsWatchIdle; front = e.lru.Front() {
		e.remove(front)
	}
}

func (e *hlsWatchEpisodes) touch(key hlsWatchKey, clock func() time.Time) (time.Time, uint64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	// Production time.Now carries a monotonic reading. Read it under the
	// lock so concurrent deliveries keep the list in time order.
	now := clock()
	e.expireLocked(now)
	e.stamp++
	entry := hlsWatchEntry{key: key, at: now, stamp: e.stamp}
	if active := e.viewers[key]; active != nil {
		retry := active.Value.(hlsWatchEntry).retry
		active.Value = entry
		e.lru.MoveToBack(active)
		if retry {
			return now, entry.stamp
		}
		return now, 0
	}
	if e.viewers == nil {
		e.viewers = make(map[hlsWatchKey]*list.Element)
	}
	if len(e.viewers) == hlsWatchMaxViewers {
		e.remove(e.lru.Front())
	}
	e.viewers[key] = e.lru.PushBack(entry)
	return now, entry.stamp
}

func (e *hlsWatchEpisodes) remove(element *list.Element) {
	delete(e.viewers, element.Value.(hlsWatchEntry).key)
	e.lru.Remove(element)
}

func (e *hlsWatchEpisodes) failed(key hlsWatchKey, stamp uint64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	// Retry on the next delivery only if no later delivery refreshed or
	// replaced this entry. Stamps distinguish touches even at equal times.
	if current := e.viewers[key]; current != nil && current.Value.(hlsWatchEntry).stamp == stamp {
		entry := current.Value.(hlsWatchEntry)
		entry.retry = true
		current.Value = entry
	}
}

func (s *server) finishHLSLiveSegment(w http.ResponseWriter, r *http.Request, id int64, principal store.Principal, shareID int64) {
	key := hlsWatchKey{cameraID: id, viewerID: principal.SessionID}
	if principal.UserID <= 0 {
		key.viewerID, key.share = shareID, true
	}
	ctx := r.Context()
	if key.viewerID <= 0 || ctx.Err() != nil {
		return
	}
	// net/http may buffer a full Write. Flush under any existing write
	// deadline so an observable send failure doesn't start/refresh an episode.
	if err := http.NewResponseController(w).Flush(); err != nil || ctx.Err() != nil {
		return
	}
	at, stamp := s.hlsWatchEpisodes.touch(key, s.now)
	recorder, ok := s.sessions.(cameraWatchRecorder)
	if !ok || stamp == 0 {
		return
	}
	if !recordDeviceActivity(ctx, "camera watched", recorder.RecordCameraWatched, id, principal, at) {
		s.hlsWatchEpisodes.failed(key, stamp)
	}
}

func (s *server) writeLocalHLSError(w http.ResponseWriter, r *http.Request, playlist bool, err error) {
	code, detail := "332", "HLS stream unavailable"
	switch {
	case errors.Is(err, store.ErrCameraNotFound), errors.Is(err, store.ErrForbidden):
		code, detail = "215", "Camera not found"
	case errors.Is(err, fs.ErrNotExist) && playlist:
		detail = "HLS playlist не найден"
	case errors.Is(err, fs.ErrNotExist):
		code, detail = "219", "Segment not found"
	}
	s.writeError(w, r, s.api.Profile.ByNumber(code), detail)
}

func validLocalHLSSegment(name string) bool {
	return strings.HasSuffix(name, ".ts") && !strings.ContainsAny(name, "/\\") && strings.IndexFunc(name, unicode.IsControl) < 0
}

func localHLSPlaylistWithToken(body, token string) string {
	suffix := "?token=" + url.QueryEscape(token)
	// The pinned local producer emits plain relative .ts entries. Attach a
	// credential only to such same-directory URLs, never to tags, external
	// URLs, paths/aliases, or entries with an existing query or fragment.
	body = strings.ReplaceAll(body, "\r\n", "\n")
	body = strings.ReplaceAll(body, "\r", "\n")
	lines := strings.Split(strings.TrimSuffix(body, "\n"), "\n")
	for i, line := range lines {
		entry := strings.TrimSpace(line)
		if entry == "" || strings.HasPrefix(entry, "#") || strings.ContainsAny(entry, "?#") {
			continue
		}
		u, err := url.Parse(entry)
		if err == nil && !u.IsAbs() && u.Host == "" && validLocalHLSSegment(u.Path) {
			lines[i] = u.EscapedPath() + suffix
		}
	}
	return strings.Join(lines, "\n") + "\n"
}
