package httpapi

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const (
	localHLSTestSession  = "ccccccccccccccccccccccccccccccccccccccccccc"
	localHLSTestBase     = "/v1/cams/42/hls/"
	localHLSTestPlaylist = "#EXTM3U\r\n#EXTINF:2,\r\n seg_42.ts \r\n#EXT-X-ENDLIST\r\n"
)

var localHLSTestNow = time.Unix(1000, 0).UTC()

type localHLSTestRepo struct {
	stubSessions
	sessionErr, cameraErr, shareErr       error
	sessionCalls, cameraCalls, shareCalls int
}

func (r *localHLSTestRepo) AuthenticateRequest(_ context.Context, token, ua string, _ time.Time) (store.Principal, error) {
	r.sessionCalls++
	if token != localHLSTestSession {
		return store.Principal{}, store.ErrTokenInvalid
	}
	if ua != "fixture-UA" {
		return store.Principal{}, store.ErrUserAgentMismatch
	}
	return store.Principal{UserID: 5}, r.sessionErr
}

func (r *localHLSTestRepo) ReadCameraStreamSource(_ context.Context, p store.Principal, id int64) (store.CameraStreamSource, error) {
	r.cameraCalls++
	if p.UserID != 5 || id != 42 {
		return store.CameraStreamSource{}, store.ErrCameraNotFound
	}
	return store.CameraStreamSource{}, r.cameraErr
}

func (r *localHLSTestRepo) CheckShareAccess(_ context.Context, id int64, scope store.ShareScope) error {
	r.shareCalls++
	if id != 7 || scope != (store.ShareScope{Type: "stream", DeviceType: "cams", DeviceID: 42}) {
		return store.ErrShareNotFound
	}
	return r.shareErr
}

type localHLSTestReader struct {
	*strings.Reader
	closed int
}

func (r *localHLSTestReader) Close() error {
	r.closed++
	return nil
}

type localHLSTestService struct {
	playlist                    string
	segmentSize                 int64 // Optional size override to simulate a truncated source.
	playlistErr, segmentErr     error
	playlistCalls, segmentCalls int
	file                        *localHLSTestReader
}

func (s *localHLSTestService) Playlist(_ context.Context, id int64) (string, error) {
	s.playlistCalls++
	if id != 42 {
		return "", store.ErrCameraNotFound
	}
	return s.playlist, s.playlistErr
}

func (s *localHLSTestService) OpenSegment(_ context.Context, id int64, name string) (localHLSSegment, error) {
	s.segmentCalls++
	if id != 42 {
		return localHLSSegment{}, store.ErrCameraNotFound
	}
	if name != "seg_42.ts" {
		return localHLSSegment{}, fs.ErrNotExist
	}
	if s.segmentErr != nil {
		return localHLSSegment{}, s.segmentErr
	}
	s.file = &localHLSTestReader{Reader: strings.NewReader("0123456789")}
	size := s.file.Size()
	if s.segmentSize != 0 {
		size = s.segmentSize
	}
	return localHLSSegment{File: s.file, Size: size, ETag: `"fixture"`, LastModified: localHLSTestNow}, nil
}

func localHLSTestServer(t *testing.T, repo *localHLSTestRepo, service localHLSService) *server {
	t.Helper()
	s, err := newServer("test", func() time.Time { return localHLSTestNow }, repo)
	if err != nil {
		t.Fatal(err)
	}
	s.authConfig.ShareSecret = shareAccessTestSecret
	s.localHLS = service
	return s
}

func localHLSTestShare(t *testing.T, kind string, cameraID int64, exp int64) string {
	t.Helper()
	claims := jwt.MapClaims{"sha_id": 7, "user_id": 11, "type": kind, "device_type": "cams", "device_id": cameraID, "iat": localHLSTestNow.Unix(), "exp": exp}
	raw, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(shareAccessTestSecret))
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func localHLSTestRequest(method, path, auth string) *http.Request {
	r := httptest.NewRequest(method, path, nil)
	r.Header.Set("User-Agent", "fixture-UA")
	if auth != "" {
		r.Header.Set("Authorization", "Bearer "+auth)
	}
	return r
}

type hlsActivityTestRepo struct {
	*localHLSTestRepo
	*activityTestRecorder
}

func (r *hlsActivityTestRepo) AuthenticateRequest(ctx context.Context, token, ua string, now time.Time) (store.Principal, error) {
	// Use the SAME numeric ID as the share fixture to prove the namespaces
	// stay distinct; a second session for the same user is a different viewer.
	sid := int64(7)
	if token == strings.Repeat("d", 43) {
		token, sid = localHLSTestSession, 8
	}
	p, err := r.localHLSTestRepo.AuthenticateRequest(ctx, token, ua, now)
	p.SessionID, p.Role = sid, "user"
	return p, err
}

type hlsActivityWriter struct {
	*httptest.ResponseRecorder
	short, writeError, flushError bool
}

func (w *hlsActivityWriter) Write(p []byte) (int, error) {
	if len(p) > 0 && w.short {
		return w.ResponseRecorder.Write(p[:len(p)-1])
	}
	if w.writeError {
		return 0, io.ErrClosedPipe
	}
	return w.ResponseRecorder.Write(p)
}

func (w *hlsActivityWriter) FlushError() error {
	if w.flushError {
		return io.ErrClosedPipe
	}
	w.Flush()
	return nil
}

func TestLocalHLSWatchEpisodes(t *testing.T) {
	base := &localHLSTestRepo{}
	media := &localHLSTestService{playlist: localHLSTestPlaylist}
	s := localHLSTestServer(t, base, media)
	record := &activityTestRecorder{t: t}
	s.sessions = &hlsActivityTestRepo{base, record}
	now := localHLSTestNow
	s.now = func() time.Time { return now }
	share := localHLSTestShare(t, "stream", 42, 1200)
	segment := localHLSTestBase + "seg_42.ts"
	get := func(w http.ResponseWriter, path, token, byteRange string) {
		t.Helper()
		r := localHLSTestRequest(http.MethodGet, path, token)
		if byteRange != "" {
			r.Header.Set("Range", byteRange)
		}
		s.ServeHTTP(w, r)
	}
	for _, tc := range []struct {
		path, token, byteRange string
		want                   int
	}{
		{localHLSTestBase + "playlist.m3u8", localHLSTestSession, "", 200},
		{segment, "", "", 401},
		{localHLSTestBase + "missing.ts", localHLSTestSession, "", 404},
		{segment, localHLSTestSession, "nonsense", 400},
		{segment, localHLSTestSession, "bytes=50-", 416},
	} {
		w := httptest.NewRecorder()
		get(w, tc.path, tc.token, tc.byteRange)
		if w.Code != tc.want {
			t.Fatalf("%s %q: status = %d, want %d", tc.path, tc.byteRange, w.Code, tc.want)
		}
	}
	media.segmentSize = 11
	get(httptest.NewRecorder(), segment, localHLSTestSession, "")
	media.segmentSize = 0
	get(&hlsActivityWriter{ResponseRecorder: httptest.NewRecorder(), short: true}, segment, localHLSTestSession, "bytes=0-1,4-5")
	get(&hlsActivityWriter{ResponseRecorder: httptest.NewRecorder(), writeError: true}, segment, localHLSTestSession, "")
	get(&hlsActivityWriter{ResponseRecorder: httptest.NewRecorder(), flushError: true}, segment, localHLSTestSession, "")
	if len(record.calls) != 0 || len(s.hlsWatchEpisodes.viewers) != 0 {
		t.Fatal("an unsuccessful delivery or playlist started an episode")
	}

	w := httptest.NewRecorder()
	get(w, segment, localHLSTestSession, "bytes=1-2")
	if w.Code != http.StatusPartialContent || w.Body.String() != "12" || !w.Flushed {
		t.Fatalf("range response = %d, %q, flushed %t", w.Code, w.Body, w.Flushed)
	}
	actor := &store.Principal{UserID: 5, SessionID: 7, Role: "user"}
	record.assertCall("watched", 42, actor)
	for _, seconds := range []time.Duration{10, 20, 40} {
		now = localHLSTestNow.Add(seconds * time.Second)
		get(httptest.NewRecorder(), segment+"?token="+dashShareAccessFixture(localHLSTestSession), "", "")
	}
	if len(record.calls) != 1 {
		t.Fatal("episode did not slide or dashed session created a new viewer")
	}
	get(httptest.NewRecorder(), segment, strings.Repeat("d", 43), "")
	get(httptest.NewRecorder(), segment+"?token="+dashShareAccessFixture(share), "", "")
	get(httptest.NewRecorder(), segment, share, "")
	if len(record.calls) != 3 || record.calls[1].actor == nil || record.calls[1].actor.SessionID != 8 || record.calls[2].actor != nil {
		t.Fatalf("unexpected session/share episode calls: %+v", record.calls)
	}
	if got := s.hlsWatchEpisodes.count(now); got != 3 {
		t.Fatalf("active session/share episodes = %d, want 3", got)
	}
	// A failed response while active must not refresh the original episode.
	now = now.Add(29 * time.Second)
	get(&hlsActivityWriter{ResponseRecorder: httptest.NewRecorder(), short: true}, segment, localHLSTestSession, "")
	now = now.Add(time.Second)
	get(httptest.NewRecorder(), segment, localHLSTestSession, "")
	if len(record.calls) != 4 || !record.calls[3].at.Equal(now) || *record.calls[3].actor != *actor {
		t.Fatalf("episode did not reopen at the idle boundary: %+v", record.calls)
	}
	base.shareErr = store.ErrShareNotFound
	w = httptest.NewRecorder()
	get(w, segment, share, "")
	if w.Code != 401 || len(record.calls) != 4 {
		t.Fatal("cached episode bypassed share revocation")
	}
}

func TestHLSWatchEpisodeCapacity(t *testing.T) {
	var e hlsWatchEpisodes
	clock := func() time.Time { return localHLSTestNow }
	for viewer := int64(1); viewer <= hlsWatchMaxViewers; viewer++ {
		e.touch(hlsWatchKey{cameraID: 42, viewerID: viewer}, clock)
	}
	keep := hlsWatchKey{cameraID: 42, viewerID: 1}
	evict := hlsWatchKey{cameraID: 42, viewerID: 2}
	if _, stamp := e.touch(keep, clock); stamp != 0 {
		t.Fatal("retouch opened a second episode")
	}
	if _, stamp := e.touch(hlsWatchKey{cameraID: 43, viewerID: 1}, clock); stamp == 0 {
		t.Fatal("distinct camera failed to open another episode")
	}
	if len(e.viewers) != hlsWatchMaxViewers || e.lru.Len() != hlsWatchMaxViewers || e.viewers[keep] == nil || e.viewers[evict] != nil {
		t.Fatal("episode cache did not evict its least recently active key at capacity")
	}
}

func TestHLSWatchEpisodeFailedWrite(t *testing.T) {
	for _, concurrentlyTouched := range []bool{false, true} {
		name := "retry untouched"
		if concurrentlyTouched {
			name = "preserve concurrent touch"
		}
		t.Run(name, func(t *testing.T) {
			base := &localHLSTestRepo{}
			s := localHLSTestServer(t, base, nil)
			started, release, completed := make(chan struct{}), make(chan struct{}), make(chan struct{})
			open := true
			defer func() {
				if open {
					close(release)
				}
			}()
			record := &activityTestRecorder{t: t, err: errors.New("synthetic telemetry failure")}
			record.onRecord = func(ctx context.Context) {
				close(started)
				select {
				case <-release:
				case <-ctx.Done():
					t.Error("concurrent episode touch blocked on the SQL write")
				}
			}
			s.sessions = &hlsActivityTestRepo{base, record}
			finish := func() {
				r := localHLSTestRequest(http.MethodGet, localHLSTestBase+"seg_42.ts", localHLSTestSession)
				s.finishHLSLiveSegment(httptest.NewRecorder(), r, 42, store.Principal{UserID: 5, SessionID: 7}, 0)
			}
			go func() {
				defer close(completed)
				finish()
			}()
			select {
			case <-started:
			case <-time.After(deviceActivityTimeout):
				t.Fatal("first write never started")
			}
			if concurrentlyTouched {
				finish()
			}
			close(release)
			open = false
			<-completed
			if s.hlsWatchEpisodes.count(s.now()) != 1 {
				t.Fatal("failed activity persistence lost a delivered episode")
			}
			record.onRecord, record.err = nil, nil
			finish()
			want := 2
			if concurrentlyTouched {
				want = 1
			}
			if len(record.calls) != want {
				t.Fatalf("got %d writes, want %d", len(record.calls), want)
			}
		})
	}
}

func TestLocalHLSPlaylistCredentials(t *testing.T) {
	share := localHLSTestShare(t, "stream", 42, 1100)
	dashedShare := dashShareAccessFixture(share)
	dashedSession := dashShareAccessFixture(localHLSTestSession)
	for _, tc := range []struct {
		name, auth, query, propagated string
		status, cameras, shares       int
	}{
		{name: "header session", auth: localHLSTestSession, status: 200, cameras: 1},
		{name: "ignored query is never copied", auth: localHLSTestSession, query: "?token=unvalidated", status: 200, cameras: 1},
		{name: "query session", query: "?token=" + dashedSession, propagated: dashedSession, status: 200, cameras: 1},
		{name: "last query token", query: "?token=unvalidated&token=" + dashedShare, propagated: dashedShare, status: 200, shares: 1},
		{name: "share header", auth: share, status: 200, shares: 1},
		{name: "bad header does not fall back", auth: "bad", query: "?token=" + share, status: 401},
		{name: "missing credential", status: 401},
		{name: "wrong camera", query: "?token=" + localHLSTestShare(t, "stream", 43, 1100), status: 401},
		{name: "wrong share kind", query: "?token=" + localHLSTestShare(t, "record", 42, 1100), status: 401},
		{name: "expired share", query: "?token=" + localHLSTestShare(t, "stream", 42, 1000), status: 401},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &localHLSTestRepo{}
			media := &localHLSTestService{playlist: localHLSTestPlaylist}
			s := localHLSTestServer(t, repo, media)
			w := httptest.NewRecorder()
			s.ServeHTTP(w, localHLSTestRequest(http.MethodGet, localHLSTestBase+"playlist.m3u8"+tc.query, tc.auth))
			if w.Code != tc.status || repo.cameraCalls != tc.cameras || repo.shareCalls != tc.shares {
				t.Fatalf("status %d, camera checks %d, share checks %d", w.Code, repo.cameraCalls, repo.shareCalls)
			}
			if tc.status != http.StatusOK {
				if media.playlistCalls != 0 {
					t.Fatal("unauthorized request reached the media service")
				}
				return
			}
			want := localHLSTestPlaylist
			if tc.propagated != "" {
				want = "#EXTM3U\n#EXTINF:2,\nseg_42.ts?token=" + tc.propagated + "\n#EXT-X-ENDLIST\n"
			}
			if media.playlistCalls != 1 || w.Body.String() != want || w.Header().Get("Content-Type") != "application/vnd.apple.mpegurl" || w.Header().Get("Cursed-Code") != "017" {
				t.Fatalf("unexpected playlist response: %q, %v", w.Body.String(), w.Header())
			}
			if w.Header().Get("Cache-Control") != "private, no-store" {
				t.Fatalf("playlist cache policy = %q", w.Header().Get("Cache-Control"))
			}
		})
	}
}

func TestLocalHLSPlaylistOnlyRewritesLocalSegments(t *testing.T) {
	other := "#EXT-X-KEY:URI=\"key.ts\"\nhttps://external.invalid/remote.ts\n//external.invalid/remote.ts\n../seg.ts\n/escalated.ts\n%2Fescaped.ts\nback%5Cslash.ts\nseg.ts?existing=1\nseg.ts#fragment\nvariant.m3u8\n\n"
	token := "escape +?&%#"
	if got, want := localHLSPlaylistWithToken(other+"seg%20one.ts", token), other+"seg%20one.ts?token="+url.QueryEscape(token)+"\n"; got != want {
		t.Fatalf("rewritten playlist = %q, want %q", got, want)
	}
}

func TestLocalHLSSegmentRangesAndRevocation(t *testing.T) {
	share := localHLSTestShare(t, "stream", 42, 1100)
	repo := &localHLSTestRepo{}
	media := &localHLSTestService{playlist: localHLSTestPlaylist}
	s := localHLSTestServer(t, repo, media)
	playlist := httptest.NewRecorder()
	s.ServeHTTP(playlist, localHLSTestRequest(http.MethodGet, localHLSTestBase+"playlist.m3u8?token="+share, ""))
	if playlist.Code != http.StatusOK {
		t.Fatalf("playlist status = %d", playlist.Code)
	}
	segmentPath := localHLSTestBase + strings.Split(playlist.Body.String(), "\n")[2]
	for _, tc := range []struct {
		rangeHeader, ifRange, body, contentRange string
		status                                   int
	}{
		{"", "", "0123456789", "", 200},
		{"bytes=2-4", `"fixture"`, "234", "bytes 2-4/10", 206},
		{"bytes=2-4", `"stale"`, "0123456789", "", 200},
		{"bytes=2-4", localHLSTestNow.Format(http.TimeFormat), "234", "bytes 2-4/10", 206},
		{rangeHeader: "garbage", status: 400, body: "Malformed range header."},
		{rangeHeader: "bytes=50-60", status: 416, contentRange: "bytes */10"},
	} {
		r := localHLSTestRequest(http.MethodGet, segmentPath, "")
		r.Header.Set("If-None-Match", `"fixture"`) // FileResponse ignores this precondition.
		if tc.rangeHeader != "" {
			r.Header.Set("Range", tc.rangeHeader)
		}
		if tc.ifRange != "" {
			r.Header.Set("If-Range", tc.ifRange)
		}
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if w.Code != tc.status || w.Body.String() != tc.body || w.Header().Get("Content-Range") != tc.contentRange {
			t.Fatalf("Range %q: status %d, body %q, headers %v", tc.rangeHeader, w.Code, w.Body.String(), w.Header())
		}
		if w.Header().Get("Cursed-Code") != "017" || w.Header().Get("Cache-Control") != "private, no-store" || media.file == nil || media.file.closed != 1 {
			t.Fatalf("Range %q: headers %v, file %+v", tc.rangeHeader, w.Header(), media.file)
		}
		if tc.status < 400 && (w.Header().Get("Content-Type") != "video/mp2t" || w.Header().Get("Accept-Ranges") != "bytes" || w.Header().Get("ETag") != `"fixture"`) {
			t.Fatalf("Range %q: media headers %v", tc.rangeHeader, w.Header())
		}
	}
	if repo.shareCalls != 7 || media.segmentCalls != 6 {
		t.Fatalf("share checks = %d, segment opens = %d", repo.shareCalls, media.segmentCalls)
	}
	repo.shareErr = store.ErrShareNotFound
	w := httptest.NewRecorder()
	s.ServeHTTP(w, localHLSTestRequest(http.MethodGet, segmentPath, ""))
	if w.Code != http.StatusUnauthorized || media.segmentCalls != 6 || repo.shareCalls != 8 || w.Header().Get("Cache-Control") != "private, no-store" {
		t.Fatalf("revoked share response: %d, %v, segment opens %d, share checks %d", w.Code, w.Header(), media.segmentCalls, repo.shareCalls)
	}
}

func TestLocalHLSRoutesAndErrors(t *testing.T) {
	for _, tc := range []struct {
		name, method, asset, code           string
		sessionErr, cameraErr, serviceErr   error
		disabled                            bool
		status, playlistCalls, segmentCalls int
	}{
		{name: "disabled", asset: "playlist.m3u8", disabled: true, status: 404, code: "217"},
		{name: "archive not handled", asset: "archive/playlist.m3u8", status: 404, code: "217"},
		{name: "OPTIONS not handled", method: http.MethodOptions, asset: "playlist.m3u8", status: 404, code: "217"},
		{name: "nested encoded path", asset: "dir%2Fseg_42.ts", status: 404, code: "217"},
		{name: "backslash", asset: "..%5Cseg_42.ts", status: 404, code: "219"},
		{name: "control char", asset: "seg%00.ts", status: 404, code: "219"},
		{name: "wrong extension", asset: "other.mp4", status: 404, code: "219"},
		{name: "expired session", asset: "seg_42.ts", sessionErr: store.ErrTokenExpired, status: 401, code: "170"},
		{name: "hidden camera", asset: "seg_42.ts", cameraErr: store.ErrCameraNotFound, status: 404, code: "215"},
		{name: "empty playlist", asset: "playlist.m3u8", status: 500, code: "332", playlistCalls: 1},
		{name: "missing segment", asset: "missing.ts", status: 404, code: "219", segmentCalls: 1},
		{name: "segment service error", asset: "seg_42.ts", serviceErr: errors.New("synthetic failure"), status: 500, code: "332", segmentCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &localHLSTestRepo{sessionErr: tc.sessionErr, cameraErr: tc.cameraErr}
			media := &localHLSTestService{segmentErr: tc.serviceErr}
			s := localHLSTestServer(t, repo, media)
			if tc.disabled {
				s.localHLS = nil
			}
			w := httptest.NewRecorder()
			s.ServeHTTP(w, localHLSTestRequest(tc.method, localHLSTestBase+tc.asset, localHLSTestSession))
			if w.Code != tc.status || !strings.Contains(w.Body.String(), `"code":"`+tc.code+`"`) || media.segmentCalls != tc.segmentCalls || media.playlistCalls != tc.playlistCalls {
				t.Fatalf("status %d, body %q, opens %d, playlist reads %d", w.Code, w.Body.String(), media.segmentCalls, media.playlistCalls)
			}
		})
	}
}
