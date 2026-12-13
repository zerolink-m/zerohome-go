package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/providers/ufanet"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const (
	ufanetFixtureHost = "synthetic.ufanet.ru"
	ufanetFixtureBase = "https://" + ufanetFixtureHost + "/synthetic/"
	ufanetFixtureLive = ufanetFixtureBase + "live.m3u8?token=synthetic-source-token"
	ufanetFixtureVOD  = ufanetFixtureBase + "archive.m3u8?token=synthetic-source-token"
	ufanetFixtureURI  = ufanetFixtureBase + "segment.ts?stream=synthetic&token=synthetic-source-token"
	ufanetFixtureBody = "\x47\x00\xffsynthetic"
	ufanetArchiveQS   = "?start=900&duration=120"
)

type ufanetFixtureSessions struct{ localHLSTestRepo }

func (r *ufanetFixtureSessions) AuthenticateRequest(ctx context.Context, token, ua string, now time.Time) (store.Principal, error) {
	p, err := r.localHLSTestRepo.AuthenticateRequest(ctx, token, ua, now)
	if err != nil {
		return store.Principal{}, err
	}
	p.Role, p.SessionID = "user", 23
	return p, nil
}

func ufanetFixtureTestSetup(t *testing.T, overrides map[string]ufanet.FixtureResponse) (*server, *ufanetHLSFixture, *ufanetFixtureSessions) {
	t.Helper()
	playlist := "\xef\xbb\xbf#EXTM3U\r\n# Keep synthetic-source-token out of the playlist\r\n" +
		"#EXT-X-MAP:URI=\"init.mp4?token=synthetic-source-token\"\r\n" +
		"#EXTINF:2,synthetic-source-token\r\nsegment.ts?stream=synthetic&token=synthetic-source-token\r\n"
	responses := map[string]ufanet.FixtureResponse{
		ufanetFixtureLive: {Body: playlist},
		ufanetFixtureVOD:  {Body: playlist + "#EXT-X-ENDLIST\r\n"},
		ufanetFixtureURI:  {Body: ufanetFixtureBody, ContentType: "video/mp2t; unused=synthetic-source-token"},
		ufanetFixtureBase + "init.mp4?token=synthetic-source-token": {Body: "synthetic-init"},
	}
	for key, response := range overrides {
		responses[key] = response
	}
	transport, err := ufanet.NewFixtureTransport(responses)
	if err != nil {
		t.Fatal(err)
	}
	client, err := ufanet.NewFixtureClient(ufanetFixtureHost, transport)
	if err != nil {
		t.Fatal(err)
	}
	codec, err := ufanet.NewCodec("synthetic-descriptor-fixture-key")
	if err != nil {
		t.Fatal(err)
	}
	repo := &ufanetFixtureSessions{}
	s, err := newServer("test", func() time.Time { return time.Unix(5000, 0).UTC() }, repo)
	if err != nil {
		t.Fatal(err)
	}
	s.authConfig.ShareSecret = shareAccessTestSecret
	scope, err := ufanet.ArchiveScope(900, 120)
	if err != nil {
		t.Fatal(err)
	}
	return s, &ufanetHLSFixture{
		cameraID: 42, client: client, codec: codec, host: ufanetFixtureHost, liveURL: ufanetFixtureLive,
		archiveURLs: map[string]string{scope: ufanetFixtureVOD},
		authorize:   func(context.Context, store.Principal, int64) error { return nil },
	}, repo
}

// Exercise actual HTTP dispatch in memory, without a listener.
func ufanetFixtureTestRequest(s *server, path, auth string) *httptest.ResponseRecorder {
	r := localHLSTestRequest(http.MethodGet, path, auth)
	r.Header.Set("Range", "bytes=1-2")
	r.Header.Set("If-None-Match", "*")
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func TestUfanetHLSFixtureWatchEpisodes(t *testing.T) {
	for _, tc := range []struct {
		name string
		live ufanet.FixtureResponse
	}{
		{"nonempty", ufanet.FixtureResponse{Body: ufanetFixtureBody, ContentType: "video/mp2t"}},
		{"empty", ufanet.FixtureResponse{}},
		{"upstream failure", ufanet.FixtureResponse{StatusCode: http.StatusServiceUnavailable}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, fixture, repo := ufanetFixtureTestSetup(t, map[string]ufanet.FixtureResponse{ufanetFixtureURI: tc.live})
			s.fixtureUfanetHLS = fixture
			record := &activityTestRecorder{t: t}
			s.sessions = &struct {
				*ufanetFixtureSessions
				*activityTestRecorder
			}{repo, record}
			now := s.now()
			s.now = func() time.Time { return now }
			share := localHLSTestShare(t, "stream", 42, 5100)
			livePath := localHLSTestBase + "playlist.m3u8"
			archivePath := localHLSTestBase + "archive/playlist.m3u8" + ufanetArchiveQS
			// Use init bytes for archive so it returns 200 even in failure cases
			// for the live fixture endpoint.
			resourcePath := func(path, prefix string) string {
				t.Helper()
				w := ufanetFixtureTestRequest(s, path, localHLSTestSession)
				if w.Code != http.StatusOK {
					t.Fatalf("playlist status = %d", w.Code)
				}
				for _, line := range strings.Split(w.Body.String(), "\n") {
					if ref, ok := strings.CutPrefix(line, prefix); ok {
						return strings.TrimSuffix(ref, `"`)
					}
				}
				t.Fatal("rewritten resource missing from playlist")
				return ""
			}
			live := localHLSTestBase + "u-" + resourcePath(livePath, "u-")
			archive := localHLSTestBase + "archive/" + resourcePath(archivePath, `#EXT-X-MAP:URI="`)
			if w := ufanetFixtureTestRequest(s, archive, localHLSTestSession); w.Code != http.StatusOK || w.Body.String() != "synthetic-init" {
				t.Fatalf("archive status/body = %d / %q", w.Code, w.Body)
			}
			for _, w := range []*hlsActivityWriter{
				{ResponseRecorder: httptest.NewRecorder(), short: true},
				{ResponseRecorder: httptest.NewRecorder(), writeError: true},
				{ResponseRecorder: httptest.NewRecorder(), flushError: true},
			} {
				s.ServeHTTP(w, localHLSTestRequest(http.MethodGet, live, localHLSTestSession))
			}
			if len(record.calls) != 0 || len(s.hlsWatchEpisodes.viewers) != 0 {
				t.Fatal("playlist, archive or failed send started an episode")
			}
			w := ufanetFixtureTestRequest(s, live, localHLSTestSession)
			if tc.live.Body == "" {
				want := http.StatusOK
				if tc.live.StatusCode != 0 {
					want = http.StatusInternalServerError
				}
				if w.Code != want || len(record.calls) != 0 || len(s.hlsWatchEpisodes.viewers) != 0 {
					t.Fatalf("empty or failed upstream response: status %d, watch calls %d", w.Code, len(record.calls))
				}
				return
			}
			if w.Code != http.StatusOK || w.Body.String() != ufanetFixtureBody || !w.Flushed {
				t.Fatalf("live status/body = %d / %q, flushed %t", w.Code, w.Body, w.Flushed)
			}
			actor := &store.Principal{UserID: 5, SessionID: 23, Role: "user"}
			ufanetFixtureTestRequest(s, live+"?token="+dashShareAccessFixture(localHLSTestSession), "")
			ufanetFixtureTestRequest(s, live, share)
			ufanetFixtureTestRequest(s, live+"?token="+share, "")
			if len(record.calls) != 2 || record.calls[0].id != 42 || record.calls[0].actor == nil || *record.calls[0].actor != *actor || record.calls[1].actor != nil {
				t.Fatalf("unexpected live watch calls: %+v", record.calls)
			}
			now = now.Add(hlsWatchIdle)
			ufanetFixtureTestRequest(s, live, localHLSTestSession)
			if len(record.calls) != 3 || !record.calls[2].at.Equal(now) {
				t.Fatalf("Ufanet episode did not reopen at idle boundary: %+v", record.calls)
			}
		})
	}
}

func TestUfanetHLSFixturePlaylistAndResources(t *testing.T) {
	share := localHLSTestShare(t, "stream", 42, 5100)
	for _, tc := range []struct {
		name, asset, auth, queryToken, echoed, code string
		archive                                     bool
		principal                                   store.Principal
	}{
		{"live bearer wins", "playlist.m3u8", localHLSTestSession, "ignored-token", "", "017", false, store.Principal{UserID: 5, SessionID: 23, Role: "user"}},
		{"live share", "playlist.m3u8", "", share, share, "017", false, store.Principal{}},
		{"archive session", "archive/playlist.m3u8", "", dashShareAccessFixture(localHLSTestSession), dashShareAccessFixture(localHLSTestSession), "000", true, store.Principal{UserID: 5, SessionID: 23, Role: "user"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, fixture, repo := ufanetFixtureTestSetup(t, nil)
			s.fixtureUfanetHLS = fixture
			// Simultaneous local HLS must not claim provider playlists/resources.
			local := &localHLSTestService{playlist: localHLSTestPlaylist}
			s.localHLS = local
			checks := 0
			fixture.authorize = func(_ context.Context, p store.Principal, id int64) error {
				checks++
				if p != tc.principal || id != 42 {
					t.Fatalf("unexpected authority passed to visibility check: %+v, %d", p, id)
				}
				return nil
			}
			qs := "?"
			if tc.archive {
				qs = ufanetArchiveQS + "&"
			}
			path := localHLSTestBase + tc.asset + qs + "token=" + url.QueryEscape(tc.queryToken)
			w := ufanetFixtureTestRequest(s, path, tc.auth)
			body := w.Body.String()
			if w.Code != 200 || w.Header().Get("Cursed-Code") != tc.code || w.Header().Get("Content-Type") != "application/vnd.apple.mpegurl" ||
				!strings.Contains(w.Header().Get("Cache-Control"), "no-store") || strings.Contains(body, ufanetFixtureHost) || strings.Contains(body, "synthetic-source-token") ||
				strings.Contains(body, "ignored-token") || strings.Contains(body, "#EXT-X-ENDLIST") != tc.archive {
				t.Fatalf("unsafe or unexpected playlist: HTTP %d", w.Code)
			}
			refs := 0
			for _, line := range strings.Split(body, "\n") {
				if strings.HasPrefix(line, "#EXT-X-MAP:URI=\"") {
					line = strings.TrimSuffix(strings.TrimPrefix(line, "#EXT-X-MAP:URI=\""), "\"")
				} else if line == "" || strings.HasPrefix(line, "#") {
					continue
				}
				ref, err := url.Parse(line)
				if err != nil || ref.IsAbs() || ref.Host != "" || ref.Query().Get("token") != tc.echoed {
					t.Fatal("playlist did not supply a scoped relative descriptor with the expected credential")
				}
				if tc.archive && (ref.Query().Get("start") != "900" || ref.Query().Get("duration") != "120") {
					t.Fatal("missing archive coordinates in resource URL")
				}
				base, _ := url.Parse(path)
				resource := ufanetFixtureTestRequest(s, base.ResolveReference(ref).String(), tc.auth)
				if resource.Code != 200 || resource.Header().Get("Cursed-Code") != tc.code || resource.Header().Get("Content-Range") != "" ||
					resource.Header().Get("Content-Length") != strconv.Itoa(resource.Body.Len()) || !strings.Contains(resource.Header().Get("Cache-Control"), "no-store") {
					t.Fatalf("resource did not return a full no-store response: HTTP %d", resource.Code)
				}
				switch refs {
				case 0:
					if resource.Body.String() != "synthetic-init" || resource.Header().Get("Content-Type") != "application/octet-stream" {
						t.Fatal("initialization resource differs from in-memory fixture")
					}
				case 1:
					if resource.Body.String() != ufanetFixtureBody || resource.Header().Get("Content-Type") != "video/mp2t" {
						t.Fatal("segment differs from in-memory fixture")
					}
				}
				refs++
			}
			if refs != 2 || checks != 3 || (tc.principal.UserID == 0 && repo.shareCalls != 3) || (tc.principal.UserID != 0 && repo.shareCalls != 0) {
				t.Fatalf("refs=%d, visibility checks=%d, share checks=%d", refs, checks, repo.shareCalls)
			}
			if local.playlistCalls != 0 || local.segmentCalls != 0 {
				t.Fatal("local HLS handled a Ufanet fixture request")
			}
			if tc.principal.UserID == 0 {
				// A previously successful descriptor is not authorization on its own.
				for _, line := range strings.Split(body, "\n") {
					if !strings.HasPrefix(line, "u-") {
						continue
					}
					repo.shareErr = store.ErrShareNotFound
					denied := ufanetFixtureTestRequest(s, localHLSTestBase+line, "")
					if denied.Code != http.StatusUnauthorized || checks != 3 || repo.shareCalls != 4 {
						t.Fatal("resource request bypassed live share revocation")
					}
					break
				}
			}
		})
	}
}

func TestUfanetHLSFixtureScopeAndRedactedFailures(t *testing.T) {
	s, fixture, repo := ufanetFixtureTestSetup(t, map[string]ufanet.FixtureResponse{
		ufanetFixtureLive: {StatusCode: 302, Location: "https://outside.invalid/synthetic-source-token"},
		ufanetFixtureVOD:  {Body: "#EXTM3U\nhttps://outside.invalid/synthetic-source-token\n"},
	})
	s.fixtureUfanetHLS = fixture
	share := localHLSTestShare(t, "stream", 42, 5100)
	seal := func(id int64, scope, host, mediaURL string, issued time.Time) string {
		t.Helper()
		key, err := fixture.codec.SealResource(id, mediaURL, host, scope, issued)
		if err != nil {
			t.Fatal(err)
		}
		return key
	}
	archiveScope, _ := ufanet.ArchiveScope(900, 120)
	live := seal(42, ufanet.LiveScope, ufanetFixtureHost, ufanetFixtureURI, s.now())
	archive := seal(42, archiveScope, ufanetFixtureHost, ufanetFixtureURI, s.now())
	otherCam := seal(41, ufanet.LiveScope, ufanetFixtureHost, ufanetFixtureURI, s.now())
	expired := seal(42, ufanet.LiveScope, ufanetFixtureHost, ufanetFixtureURI, s.now().Add(-3601*time.Second))
	otherHost := seal(42, ufanet.LiveScope, "elsewhere.ufanet.ru", "https://elsewhere.ufanet.ru/seg.ts", s.now())
	tamperedLastByte := "A"
	if live[15] == 'A' {
		tamperedLastByte = "B"
	}
	tampered := live[:15] + tamperedLastByte + live[16:]
	checks := 0
	var authorizeErr error
	fixture.authorize = func(context.Context, store.Principal, int64) error {
		checks++
		return authorizeErr
	}
	for _, tc := range []struct {
		name, path, auth, code string
		status, checks         int
		authorizeErr           error
	}{
		{"missing auth", localHLSTestBase + "playlist.m3u8", "", "177", 401, 0, nil},
		{"archive share", localHLSTestBase + "archive/playlist.m3u8" + ufanetArchiveQS, share, "167", 401, 0, nil},
		{"archive query share", localHLSTestBase + "archive/resource/" + archive + ufanetArchiveQS + "&token=" + share, "", "167", 401, 0, nil},
		{"archive bounds missing", localHLSTestBase + "archive/playlist.m3u8?start=900", localHLSTestSession, "271", 422, 0, nil},
		{"archive duration above limit", localHLSTestBase + "archive/playlist.m3u8?start=900&duration=86401", localHLSTestSession, "066", 400, 0, nil},
		{"archive ambiguous scope", localHLSTestBase + "archive/resource/" + archive + ufanetArchiveQS + "&duration=121", localHLSTestSession, "066", 400, 0, nil},
		{"archive malformed query", localHLSTestBase + "archive/playlist.m3u8?start=%zz&duration=120", localHLSTestSession, "066", 400, 0, nil},
		{"other camera", "/v1/cams/43/hls/u-" + live + ".ts", localHLSTestSession, "215", 404, 0, nil},
		{"invalid id redacted", "/v1/cams/synthetic-source-token/hls/u-" + live + ".ts", localHLSTestSession, "269", 422, 0, nil},
		{"non-provider asset", localHLSTestBase + "local.ts", localHLSTestSession, "219", 404, 0, nil},
		{"wrong camera in descriptor", localHLSTestBase + "u-" + otherCam + ".ts", localHLSTestSession, "332", 500, 1, nil},
		{"wrong host in descriptor", localHLSTestBase + "u-" + otherHost + ".ts", localHLSTestSession, "332", 500, 1, nil},
		{"live expiry", localHLSTestBase + "u-" + expired + ".ts", localHLSTestSession, "332", 500, 1, nil},
		{"tampered descriptor", localHLSTestBase + "u-" + tampered + ".ts", localHLSTestSession, "332", 500, 1, nil},
		{"archive descriptor in live", localHLSTestBase + "u-" + archive + ".ts", localHLSTestSession, "332", 500, 1, nil},
		{"live descriptor in archive", localHLSTestBase + "archive/resource/" + live + ufanetArchiveQS, localHLSTestSession, "332", 500, 1, nil},
		{"archive start mismatch", localHLSTestBase + "archive/resource/" + archive + "?start=901&duration=120", localHLSTestSession, "332", 500, 1, nil},
		{"archive duration mismatch", localHLSTestBase + "archive/resource/" + archive + "?start=900&duration=121", localHLSTestSession, "332", 500, 1, nil},
		{"provider redirect", localHLSTestBase + "playlist.m3u8", localHLSTestSession, "361", 502, 1, nil},
		{"unmapped archive", localHLSTestBase + "archive/playlist.m3u8?start=901&duration=120&source=" + url.QueryEscape(ufanetFixtureVOD), localHLSTestSession, "361", 502, 1, nil},
		{"unsafe upstream playlist", localHLSTestBase + "archive/playlist.m3u8" + ufanetArchiveQS, localHLSTestSession, "332", 500, 1, nil},
		{"live visibility revoked", localHLSTestBase + "u-" + live + ".ts", share, "215", 404, 1, store.ErrForbidden},
		{"archive authorization error redacted", localHLSTestBase + "archive/resource/" + archive + ufanetArchiveQS, localHLSTestSession, "332", 500, 1, errors.New("synthetic-source-token")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checks, authorizeErr = 0, tc.authorizeErr
			w := ufanetFixtureTestRequest(s, tc.path, tc.auth)
			var envelope struct{ Code string }
			if err := json.Unmarshal(w.Body.Bytes(), &envelope); err != nil || w.Code != tc.status || envelope.Code != tc.code || checks != tc.checks {
				t.Fatalf("HTTP=%d code=%q visibility checks=%d", w.Code, envelope.Code, checks)
			}
			for _, secret := range []string{"synthetic-source-token", ufanetFixtureHost, share, live, archive, tampered, localHLSTestSession} {
				if strings.Contains(w.Body.String(), secret) {
					t.Fatal("failure response exposed sensitive fixture input")
				}
			}
			if w.Header().Get("Location") != "" || !strings.Contains(w.Header().Get("Cache-Control"), "no-store") {
				t.Fatal("failure response leaked redirect or omitted cache prevention")
			}
		})
	}
	if repo.shareCalls != 1 {
		t.Fatalf("archive consulted stream shares: total share checks=%d", repo.shareCalls)
	}
}

func TestUfanetHLSFixtureBoundsCredentialPropagation(t *testing.T) {
	body := "#EXTM3U\n" + strings.Repeat("u-fixture.ts\n", 8192)
	if got, ok := ufanetHLSPlaylistWithToken(body, strings.Repeat("x", 8192), false); ok || got != "" {
		t.Fatal("oversized rewritten playlist was not rejected atomically")
	}
}

func TestUfanetHLSFixtureLeavesOtherRoutesAlone(t *testing.T) {
	s, fixture, _ := ufanetFixtureTestSetup(t, nil)
	for _, asset := range []string{"playlist.m3u8", "u-fixture.ts", "archive/playlist.m3u8" + ufanetArchiveQS, "archive/resource/fixture" + ufanetArchiveQS} {
		w := ufanetFixtureTestRequest(s, localHLSTestBase+asset, localHLSTestSession)
		if w.Code != http.StatusNotFound || !strings.Contains(w.Body.String(), `"code":"217"`) {
			t.Fatal("Ufanet fixture route enabled by default")
		}
	}
	for _, tc := range []struct{ method, path string }{
		{http.MethodPost, localHLSTestBase + "playlist.m3u8"},
		{http.MethodGet, "/v1/cams/43/hls/playlist.m3u8"},
		{http.MethodGet, "/v1/cams/43/hls/local.ts"},
		{http.MethodGet, "/v1/cams/42/recordings"},
		{http.MethodGet, localHLSTestBase + "archive/resource/one%2Ftwo"},
	} {
		r := localHLSTestRequest(tc.method, tc.path, localHLSTestSession)
		w := httptest.NewRecorder()
		if s.serveUfanetHLSFixture(w, r, fixture) || w.Body.Len() > 0 || len(w.Header()) > 0 {
			t.Fatal("fixture claimed an unrelated request")
		}
	}
}
