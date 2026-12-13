package ufanet

import (
	"crypto/sha256"
	"net/url"
	"regexp"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	maxRewrittenPlaylistBytes = 4 << 20
	maxPlaylistReferences     = 8192
)

// RewritePlaylist rewrites a media playlist into relative, camera- and
// scope-bound resource references. The only query parameters emitted are the
// archive scope's start and duration. No transport or request credentials are
// involved. The operation returns no playlist if any entry is invalid.
//
// Like the pinned Python rewrite, it rejects nested playlists and ambiguous
// resource identities. Unlike Python, it drops comments and EXTINF titles and
// fails closed on unsupported tags/attributes instead of copying arbitrary
// upstream metadata into a client-facing playlist.
func (c *Codec) RewritePlaylist(text, baseURL, host string, cameraID int64, scope string, issuedAt time.Time) (string, error) {
	if len(text) > maxPlaylistBytes {
		return "", ErrMediaTooLarge
	}
	if c == nil || !c.ready || cameraID <= 0 || scopeTTL(scope) == 0 || issuedAt.Unix() < 0 {
		return "", ErrInvalidResource
	}
	if !validResourceURL(baseURL, host) {
		return "", ErrInvalidMediaURL
	}
	if !utf8.ValidString(text) {
		return "", ErrInvalidMedia
	}
	text = strings.TrimPrefix(text, "\xef\xbb\xbf")
	text = strings.NewReplacer("\r\n", "\n", "\r", "\n").Replace(text)
	header, lines, _ := strings.Cut(text, "\n")
	if header != "#EXTM3U" {
		return "", ErrInvalidMedia
	}

	baseOrigin, basePath := splitPlaylistURL(baseURL) // validated above
	prefix, suffix := "u-", ".ts"
	if scope != LiveScope {
		start, duration, _ := strings.Cut(strings.TrimPrefix(scope, archivePrefix), ":")
		prefix, suffix = "resource/", "?start="+start+"&duration="+duration
	}
	var out strings.Builder
	out.WriteString("#EXTM3U\n")
	seen := make(map[[sha256.Size]byte]string)
	refs := 0
	write := func(s string) error {
		if len(s) > maxRewrittenPlaylistBytes-out.Len() {
			return ErrMediaTooLarge
		}
		out.WriteString(s)
		return nil
	}
	resource := func(ref string) (string, error) {
		refs++
		if refs > maxPlaylistReferences {
			return "", ErrMediaTooLarge
		}
		resolved, err := resolvePlaylistResource(baseOrigin, basePath, ref, host)
		if err != nil {
			return "", err
		}
		key, ok := playlistResourceKey(resolved)
		if !ok {
			return "", ErrInvalidMedia
		}
		if prev, found := seen[key]; found && prev != resolved {
			return "", ErrInvalidMedia
		}
		seen[key] = resolved
		token, err := c.SealResource(cameraID, resolved, host, scope, issuedAt)
		if err != nil {
			return "", err
		}
		return prefix + token + suffix, nil
	}

	for lines != "" {
		var line string
		line, lines, _ = strings.Cut(lines, "\n")
		line = strings.Trim(line, " \t")
		if line != "" && line[0] != '#' {
			local, err := resource(line)
			if err != nil {
				return "", err
			}
			line = local
		} else if strings.HasPrefix(line, "#EXT") {
			tag, value, hasValue := strings.Cut(line, ":")
			switch tag {
			case "#EXT-X-MAP", "#EXT-X-KEY", "#EXT-X-PART", "#EXT-X-PRELOAD-HINT", "#EXT-X-SERVER-CONTROL", "#EXT-X-PART-INF", "#EXT-X-SKIP", "#EXT-X-START":
				if !hasValue {
					return "", ErrInvalidMedia
				}
				if err := write(tag + ":"); err != nil {
					return "", err
				}
				if err := rewritePlaylistAttributes(tag, value, resource, write); err != nil {
					return "", err
				}
				line = ""
			default:
				var ok bool
				line, ok = safePlaylistTag(tag, value, hasValue)
				if !ok {
					return "", ErrInvalidMedia
				}
			}
		} else if line != "" {
			continue // Comments may carry arbitrary provider URLs or secrets.
		}
		if err := write(line + "\n"); err != nil {
			return "", err
		}
	}
	return out.String(), nil
}

func resolvePlaylistResource(baseOrigin, basePath, ref, host string) (string, error) {
	if len(ref) == 0 || len(ref) > maxPayloadBytes || strings.ContainsAny(ref, "#\\") || strings.Contains(ref, "{$") {
		return "", ErrInvalidMediaURL
	}
	for _, r := range ref {
		if r == utf8.RuneError || unicode.IsControl(r) || unicode.IsSpace(r) {
			return "", ErrInvalidMediaURL
		}
	}
	u, err := url.Parse(ref)
	if err != nil || u.Opaque != "" || (u.Host == "" && (u.Scheme != "" || strings.HasPrefix(ref, "//"))) {
		return "", ErrInvalidMediaURL
	}
	var resolved string
	switch {
	case u.Scheme != "":
		// Python urljoin keeps the path and query of absolute references verbatim.
		resolved = u.Scheme + ref[strings.IndexByte(ref, ':'):]
	case u.Host != "":
		resolved = "https:" + ref
	default:
		resolved = baseOrigin + joinPlaylistRelative(basePath, ref)
	}
	if !validResourceURL(resolved, host) {
		return "", ErrInvalidMediaURL
	}
	_, path := splitPlaylistURL(resolved)
	decoded, _ := url.PathUnescape(path)
	if strings.HasSuffix(strings.ToLower(decoded), ".m3u8") {
		return "", ErrInvalidMedia
	}
	return resolved, nil
}

// splitPlaylistURL keeps the URL's original path spelling, including UTF-8
// and percent escapes. It is called only after absolute URL validation.
func splitPlaylistURL(raw string) (origin, path string) {
	_, rest, _ := strings.Cut(raw, "://")
	if end := strings.IndexAny(rest, "/?"); end >= 0 {
		path, _, _ = strings.Cut(rest[end:], "?")
		return raw[:len(raw)-len(rest)+end], path
	}
	return raw, ""
}

// Resolve dot segments as in urljoin without re-escaping the original path.
func joinPlaylistRelative(basePath, ref string) string {
	path, query, hasQuery := strings.Cut(ref, "?")
	if path == "" {
		path = basePath
	} else {
		rootRelative := strings.HasPrefix(path, "/")
		if !rootRelative {
			path = basePath[:strings.LastIndexByte(basePath, '/')+1] + path
		}
		path = strings.TrimPrefix(path, "/")
		segments := make([]string, 0, strings.Count(path, "/")+1)
		for {
			part, rest, more := strings.Cut(path, "/")
			switch part {
			case "..":
				if len(segments) > 0 {
					segments = segments[:len(segments)-1]
				}
				fallthrough
			case ".":
				if !more {
					segments = append(segments, "")
				}
			case "":
				if rootRelative || !more {
					segments = append(segments, "")
				}
			default:
				segments = append(segments, part)
			}
			if !more {
				break
			}
			path = rest
		}
		path = "/" + strings.Join(segments, "/")
	}
	if hasQuery {
		path += "?" + query
	}
	return path
}

// Python's resource_key compares the escaped path and the ordered, decoded
// query pairs excluding token (case-insensitive). Keep that ambiguity check
// even though the client receives an encrypted descriptor, not this hash.
func playlistResourceKey(resolved string) ([sha256.Size]byte, bool) {
	// The resolver has already validated an absolute URL. Extract its original
	// escaped path so different spellings are not normalized by net/url.
	_, rest, _ := strings.Cut(resolved, "://")
	pathAndHost, query, _ := strings.Cut(rest, "?")
	path := ""
	if i := strings.IndexByte(pathAndHost, '/'); i >= 0 {
		path = pathAndHost[i:]
	}
	var key strings.Builder
	key.WriteString(path)
	key.WriteByte('?')
	for pair := range strings.SplitSeq(query, "&") {
		if pair == "" {
			continue
		}
		name, value, _ := strings.Cut(pair, "=")
		name, errName := url.QueryUnescape(name)
		value, errValue := url.QueryUnescape(value)
		if errName != nil || errValue != nil || !utf8.ValidString(name) || !utf8.ValidString(value) {
			return [sha256.Size]byte{}, false
		}
		if strings.EqualFold(name, "token") {
			continue
		}
		if key.Len() > len(path)+1 {
			key.WriteByte('&')
		}
		key.WriteString(url.QueryEscape(name))
		key.WriteByte('=')
		key.WriteString(url.QueryEscape(value))
	}
	return sha256.Sum256([]byte(key.String())), true
}

var (
	hlsInteger  = regexp.MustCompile(`^[0-9]{1,20}$`)
	hlsDecimal  = regexp.MustCompile(`^[0-9]{1,20}(\.[0-9]{1,20})?$`)
	hlsRange    = regexp.MustCompile(`^[0-9]{1,20}(@[0-9]{1,20})?$`)
	hlsIV       = regexp.MustCompile(`^0[xX][0-9a-fA-F]{1,32}$`)
	hlsVersions = regexp.MustCompile(`^[0-9]{1,20}(/[0-9]{1,20})*$`)
)

func safePlaylistTag(tag, value string, hasValue bool) (string, bool) {
	if !hasValue {
		switch tag {
		case "#EXT-X-ENDLIST", "#EXT-X-DISCONTINUITY", "#EXT-X-INDEPENDENT-SEGMENTS", "#EXT-X-I-FRAMES-ONLY", "#EXT-X-GAP":
			return tag, true
		}
		return "", false
	}
	var ok bool
	switch tag {
	case "#EXTINF":
		duration, _, comma := strings.Cut(value, ",")
		return tag + ":" + duration + ",", comma && hlsDecimal.MatchString(duration)
	case "#EXT-X-TARGETDURATION", "#EXT-X-VERSION", "#EXT-X-MEDIA-SEQUENCE", "#EXT-X-DISCONTINUITY-SEQUENCE":
		ok = hlsInteger.MatchString(value)
	case "#EXT-X-BYTERANGE":
		ok = hlsRange.MatchString(value)
	case "#EXT-X-PLAYLIST-TYPE":
		ok = value == "VOD" || value == "EVENT"
	case "#EXT-X-PROGRAM-DATE-TIME":
		_, err := time.Parse(time.RFC3339Nano, value)
		ok = err == nil
	}
	return tag + ":" + value, ok
}

// Parse attributes structurally so URI-looking text inside another quoted
// value cannot be mistaken for an attribute, and no malformed/duplicate URI
// can survive alongside a valid one.
func rewritePlaylistAttributes(tag, attrs string, resource func(string) (string, error), write func(string) error) error {
	seen := make(map[string]string)
	for {
		name, rest, ok := strings.Cut(attrs, "=")
		if !ok {
			return ErrInvalidMedia
		}
		if strings.EqualFold(name, "URI") {
			name = "URI"
		}
		if _, duplicate := seen[name]; duplicate {
			return ErrInvalidMedia
		}
		value, quoted := "", strings.HasPrefix(rest, `"`)
		if quoted {
			value, rest, ok = strings.Cut(rest[1:], `"`)
			if !ok || (rest != "" && rest[0] != ',') {
				return ErrInvalidMedia
			}
		} else if i := strings.IndexByte(rest, ','); i >= 0 {
			value, rest = rest[:i], rest[i:]
		} else {
			value, rest = rest, ""
		}
		if !safePlaylistAttribute(tag, name, value, quoted) {
			return ErrInvalidMedia
		}
		if name == "URI" {
			var err error
			value, err = resource(value)
			if err != nil {
				return err
			}
		}
		if len(seen) != 0 {
			if err := write(","); err != nil {
				return err
			}
		}
		seen[name] = value
		if quoted {
			value = `"` + value + `"`
		}
		if err := write(name + "=" + value); err != nil {
			return err
		}
		if rest == "" {
			break
		}
		attrs = rest[1:]
	}
	if tag == "#EXT-X-KEY" {
		method, hasURI := seen["METHOD"], seen["URI"] != ""
		if method == "" || (method == "NONE" && len(seen) != 1) || (method != "NONE" && !hasURI) {
			return ErrInvalidMedia
		}
	}
	if (tag == "#EXT-X-MAP" || tag == "#EXT-X-PART" || tag == "#EXT-X-PRELOAD-HINT") && seen["URI"] == "" {
		return ErrInvalidMedia
	}
	return nil
}

func safePlaylistAttribute(tag, name, value string, quoted bool) bool {
	switch tag + ":" + name {
	case "#EXT-X-MAP:URI", "#EXT-X-KEY:URI", "#EXT-X-PART:URI", "#EXT-X-PRELOAD-HINT:URI":
		return quoted && value != ""
	case "#EXT-X-MAP:BYTERANGE", "#EXT-X-PART:BYTERANGE":
		return quoted && hlsRange.MatchString(value)
	case "#EXT-X-KEY:METHOD":
		return !quoted && (value == "NONE" || value == "AES-128" || value == "SAMPLE-AES" || value == "SAMPLE-AES-CTR")
	case "#EXT-X-KEY:IV":
		return !quoted && hlsIV.MatchString(value)
	case "#EXT-X-KEY:KEYFORMAT":
		return quoted && value == "identity"
	case "#EXT-X-KEY:KEYFORMATVERSIONS":
		return quoted && hlsVersions.MatchString(value)
	case "#EXT-X-PRELOAD-HINT:TYPE":
		return !quoted && (value == "MAP" || value == "PART")
	case "#EXT-X-PRELOAD-HINT:BYTERANGE-START", "#EXT-X-PRELOAD-HINT:BYTERANGE-LENGTH", "#EXT-X-SKIP:SKIPPED-SEGMENTS":
		return !quoted && hlsInteger.MatchString(value)
	case "#EXT-X-SERVER-CONTROL:CAN-BLOCK-RELOAD", "#EXT-X-SERVER-CONTROL:CAN-SKIP-DATERANGES", "#EXT-X-PART:INDEPENDENT", "#EXT-X-PART:GAP", "#EXT-X-START:PRECISE":
		return !quoted && (value == "YES" || value == "NO")
	case "#EXT-X-SERVER-CONTROL:CAN-SKIP-UNTIL", "#EXT-X-SERVER-CONTROL:HOLD-BACK", "#EXT-X-SERVER-CONTROL:PART-HOLD-BACK", "#EXT-X-PART:DURATION", "#EXT-X-PART-INF:PART-TARGET":
		return !quoted && hlsDecimal.MatchString(value)
	case "#EXT-X-START:TIME-OFFSET":
		return !quoted && hlsDecimal.MatchString(strings.TrimPrefix(value, "-"))
	}
	return false
}
