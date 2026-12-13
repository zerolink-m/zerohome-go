package httpapi

import (
	"context"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/providers/ufanet"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// ufanetHLSFixture binds synthetic provider media to one HTTP camera ID. Set
// fields before injecting it and leave them immutable. The concrete client
// only accepts an in-memory fixture transport; the request never supplies an
// upstream URL, a host or provider credentials. archiveURLs uses ArchiveScope
// keys. authorize must check current camera visibility and provider availability
// on every request. It receives the original session principal (including role),
// or a zero principal for a verified, same-camera live stream share.
type ufanetHLSFixture struct {
	cameraID    int64
	client      *ufanet.Client
	codec       *ufanet.Codec
	host        string
	liveURL     string
	archiveURLs map[string]string
	authorize   func(context.Context, store.Principal, int64) error
}

// Dispatch before local HLS. Non-provider live assets on other cameras are
// left to local HLS, but provider descriptor paths must never fall through.
func (s *server) serveUfanetHLSFixture(w http.ResponseWriter, r *http.Request, fixture *ufanetHLSFixture) bool {
	if fixture == nil || fixture.cameraID <= 0 || fixture.client == nil || fixture.codec == nil || fixture.host == "" || fixture.authorize == nil || r.Method != http.MethodGet {
		return false
	}
	path, prefix := strings.CutPrefix(r.URL.Path, "/v1/cams/")
	rawID, asset, found := strings.Cut(path, "/hls/")
	if !prefix || !found || rawID == "" || asset == "" || strings.ContainsRune(rawID, '/') {
		return false
	}
	idFields := cursedapi.Record{}
	id := parseItemPathInt(idFields, "id", rawID)
	archive, playlist, token := false, asset == "playlist.m3u8", ""
	switch {
	case asset == "archive/playlist.m3u8":
		archive, playlist = true, true
	case strings.HasPrefix(asset, "archive/resource/"):
		archive, token = true, strings.TrimPrefix(asset, "archive/resource/")
		if token == "" || strings.ContainsRune(token, '/') {
			return false
		}
	case strings.ContainsRune(asset, '/'):
		return false
	case strings.HasPrefix(asset, "u-"):
		token, _ = strings.CutSuffix(strings.TrimPrefix(asset, "u-"), ".ts")
	default:
		if len(idFields) != 0 || id != fixture.cameraID {
			return false
		}
	}

	h := w.Header()
	h.Set("Cache-Control", "no-store, no-cache, must-revalidate, max-age=0")
	h.Set("Pragma", "no-cache")
	h.Set("Expires", "0")
	h.Set("X-Content-Type-Options", "nosniff")
	fail := func(code, detail string) { s.writeError(w, r, s.api.Profile.ByNumber(code), detail) }
	if len(idFields) != 0 {
		// The shared path parser keeps the input value; never echo it here.
		delete(idFields["id"].(cursedapi.Record), "value")
		s.writeSessionItems(w, r, cursedapi.Result{}, s.sessionError("269", "Request validation failed", cursedapi.Record{"path": idFields}))
		return true
	}
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		fail("066", "Invalid query parameters")
		return true
	}
	ctx, now := r.Context(), s.now()
	raw, fromQuery := recordingCredential(r)
	var principal store.Principal
	var shareID int64
	if archive {
		// Pinned archive routes accept session credentials from either location,
		// with dashed-token decoding, but never fall back to a live share.
		switch {
		case raw == "":
			err = s.sessionError("177", "Токен отсутствует", nil)
		case s.sessions == nil:
			err = s.sessionFailure("authorize Ufanet archive HLS")
		default:
			principal, err = s.authenticateRecordingSession(ctx, r.UserAgent(), raw, true, now)
			if err == nil && principal.UserID <= 0 {
				err = s.sessionError("167", "Токен невалиден или отозван", nil)
			}
		}
	} else {
		principal, shareID, err = s.authorizeHLSSegmentViewer(r, id, raw, fromQuery)
	}
	if err != nil {
		s.writeSessionItems(w, r, cursedapi.Result{}, err)
		return true
	}

	scope := ufanet.LiveScope
	if archive {
		var code string
		scope, code = ufanetArchiveRequestScope(query)
		switch code {
		case "271":
			fail(code, "A required query parameter is missing")
			return true
		case "066":
			fail(code, "Invalid query parameters")
			return true
		}
	} else if !playlist && (!strings.HasPrefix(asset, "u-") || !strings.HasSuffix(asset, ".ts")) {
		fail("219", "Segment not found")
		return true
	}
	if id != fixture.cameraID {
		fail("215", "Camera not found")
		return true
	}
	if err := fixture.authorize(ctx, principal, id); err != nil {
		if errors.Is(err, store.ErrCameraNotFound) || errors.Is(err, store.ErrForbidden) {
			fail("215", "Camera not found")
		} else {
			fail("332", "Internal server error")
		}
		return true
	}

	if playlist {
		base := fixture.liveURL
		if archive {
			base = fixture.archiveURLs[scope]
		}
		body, err := fixture.client.FetchPlaylist(ctx, base)
		if err != nil {
			fail("361", "Ucams playlist unavailable")
			return true
		}
		body, err = fixture.codec.RewritePlaylist(body, base, fixture.host, id, scope, now)
		if err != nil {
			fail("332", "Unsupported Ucams playlist")
			return true
		}
		if fromQuery {
			var ok bool
			body, ok = ufanetHLSPlaylistWithToken(body, url.QueryEscape(raw), archive)
			if !ok {
				fail("332", "Unsupported Ucams playlist")
				return true
			}
		}
		h.Set("Content-Type", "application/vnd.apple.mpegurl")
		h.Set("Content-Length", strconv.Itoa(len(body)))
		setUfanetHLSSuccessCode(h, archive)
		_, _ = io.WriteString(w, body)
		return true
	}

	body, mediaType, err := fixture.client.FetchResource(ctx, fixture.codec, token, id, scope, now)
	if err != nil {
		if archive {
			fail("332", "Ucams archive resource unavailable")
		} else {
			fail("332", "Ucams segment unavailable")
		}
		return true
	}
	// Like the pinned provider routes, ignore Range and all conditional headers.
	// Do not forward upstream Content-Type parameters or any other headers.
	mediaType, _, _ = strings.Cut(mediaType, ";")
	mediaType, _, err = mime.ParseMediaType(mediaType)
	if err != nil || !strings.ContainsRune(mediaType, '/') {
		mediaType = "application/octet-stream"
	}
	h.Set("Content-Type", mediaType)
	h.Set("Content-Length", strconv.Itoa(len(body)))
	setUfanetHLSSuccessCode(h, archive)
	if n, err := w.Write(body); !archive && len(body) > 0 && n == len(body) && err == nil {
		s.finishHLSLiveSegment(w, r, id, principal, shareID)
	}
	return true
}

func setUfanetHLSSuccessCode(h http.Header, archive bool) {
	if archive {
		h.Set("Cursed-Code", "000")
	} else {
		h.Set("Cursed-Code", "017")
	}
}

func ufanetArchiveRequestScope(query url.Values) (scope, code string) {
	start, duration := query["start"], query["duration"]
	var bounds [2]int64
	for i, values := range [][]string{start, duration} {
		if len(values) == 0 {
			continue
		}
		if len(values) != 1 {
			return "", "066"
		}
		n, err := strconv.ParseInt(values[0], 10, 64)
		if err != nil || n <= 0 || (i == 1 && n > 86400) {
			return "", "066"
		}
		bounds[i] = n
	}
	if bounds[0] == 0 || bounds[1] == 0 {
		return "", "271"
	}
	scope, err := ufanet.ArchiveScope(bounds[0], bounds[1])
	if err != nil {
		return "", "066"
	}
	return scope, ""
}

// Only the checked rewrite's relative descriptor references, including URI
// attributes, receive the validated client query credential. The regexes don't
// run on provider input and cannot add credentials to an upstream URL.
var (
	ufanetLiveRef    = regexp.MustCompile(`(?m)(^|URI=")(u-[A-Za-z0-9_-]+={0,2}\.ts)($|")`)
	ufanetArchiveRef = regexp.MustCompile(`(?m)(^|URI=")(resource/[A-Za-z0-9_-]+={0,2}\?start=[0-9]+&duration=[0-9]+)($|")`)
)

func ufanetHLSPlaylistWithToken(body, escapedToken string, archive bool) (string, bool) {
	ref, suffix := ufanetLiveRef, "?token="+escapedToken
	if archive {
		ref, suffix = ufanetArchiveRef, "&token="+escapedToken
	}
	// Keep the completed response bounded even when a query credential is
	// repeated across many descriptor URLs.
	const maxPlaylistBytes = 4 << 20
	matches := ref.FindAllStringSubmatchIndex(body, -1)
	if len(body) > maxPlaylistBytes || len(matches) > (maxPlaylistBytes-len(body))/len(suffix) {
		return "", false
	}
	var out strings.Builder
	out.Grow(len(body) + len(matches)*len(suffix))
	from := 0
	for _, match := range matches {
		end := match[5] // End of the descriptor reference, before any quote.
		out.WriteString(body[from:end])
		out.WriteString(suffix)
		from = end
	}
	out.WriteString(body[from:])
	return out.String(), true
}
