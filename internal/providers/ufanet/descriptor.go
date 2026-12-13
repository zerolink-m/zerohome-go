// Package ufanet seals and opens camera-scoped Ufanet HLS descriptors offline.
// The wire reference is app/services/ufanet_media.py and app/routers/cams/hls.py
// at Python revision 2d9667fa5862e34a8cf7240a017bc40a61cc5a61.
package ufanet

import (
	"crypto/aes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"
)

const (
	// MaxTokenBytes is the Python limit on the padded base64url descriptor.
	MaxTokenBytes = 8192
	// LiveScope is the scope string for live HLS resources.
	LiveScope = "live"

	archivePrefix     = "archive:"
	maxArchiveSeconds = 86400
	liveTTLSeconds    = 3600
	maxClockSkew      = 60 // Fernet's future clock tolerance, in seconds.
	// Largest plaintext whose padded, authenticated Fernet envelope fits.
	maxPayloadBytes = ((MaxTokenBytes/4*3-fernetOverhead)/aes.BlockSize)*aes.BlockSize - 1
)

// ErrInvalidResource is returned for invalid, expired or out-of-scope descriptors.
// It intentionally carries no token, URL, or authentication details.
var ErrInvalidResource = errors.New("ufanet: invalid resource")

// Codec is an offline Fernet descriptor codec. Construct it with NewCodec;
// the zero value cannot seal or open descriptors. It is safe for concurrent use.
// Treat all descriptors and decoded URLs as sensitive.
type Codec struct {
	key   [sha256.Size]byte
	ready bool
}

// NewCodec derives the Python Fernet key from the configured share secret.
func NewCodec(shareSecret string) (*Codec, error) {
	if shareSecret == "" || !utf8.ValidString(shareSecret) {
		return nil, errors.New("ufanet: invalid shared media secret")
	}
	h := sha256.New()
	h.Write([]byte("ufanet-hls-v1:"))
	h.Write([]byte(shareSecret))
	c := &Codec{ready: true}
	h.Sum(c.key[:0])
	return c, nil
}

// ArchiveScope constructs the scope for a positive Unix start and a duration
// of 1 through 86400 seconds, matching the pinned archive routes.
func ArchiveScope(start, duration int64) (string, error) {
	if start <= 0 || duration <= 0 || duration > maxArchiveSeconds {
		return "", ErrInvalidResource
	}
	return archivePrefix + strconv.FormatInt(start, 10) + ":" + strconv.FormatInt(duration, 10), nil
}

// SealResource authenticates a URL for a positive camera ID and a live or
// archive scope. The caller supplies the issuance clock; the IV is random.
// URLs must use HTTPS and a matching lowercase ASCII .ufanet.ru host. Neither
// method accepts ambiguous URLs that Python's permissive parser may tolerate.
func (c *Codec) SealResource(cameraID int64, mediaURL, host, scope string, issuedAt time.Time) (string, error) {
	if c == nil || !c.ready || cameraID <= 0 || scopeTTL(scope) == 0 || issuedAt.Unix() < 0 || !validResourceURL(mediaURL, host) {
		return "", ErrInvalidResource
	}
	payload := strconv.AppendInt([]byte{'['}, cameraID, 10)
	for _, field := range []string{mediaURL, host, scope} {
		payload = appendJSONString(append(payload, ','), field)
	}
	payload = append(payload, ']')
	if len(payload) > maxPayloadBytes {
		return "", ErrInvalidResource
	}
	var iv [aes.BlockSize]byte
	if _, err := rand.Read(iv[:]); err != nil {
		return "", errors.New("ufanet: cannot generate descriptor IV")
	}
	return c.seal(payload, uint64(issuedAt.Unix()), iv), nil
}

// OpenResource authenticates and validates a descriptor against the expected
// camera and exact scope. The TTL is one hour for live and archive duration
// plus one hour for archive, with Python Fernet's inclusive second boundaries.
// The URL check is lexical only; it does not authorize or resolve a destination.
func (c *Codec) OpenResource(token string, cameraID int64, scope string, now time.Time) (mediaURL, host string, err error) {
	ttl := scopeTTL(scope)
	if c == nil || !c.ready || cameraID <= 0 || ttl == 0 || now.Unix() < 0 {
		return "", "", ErrInvalidResource
	}
	payload, ok := c.open(token, uint64(now.Unix()), ttl)
	if !ok || !utf8.Valid(payload) {
		return "", "", ErrInvalidResource
	}
	var fields []json.RawMessage
	var savedID int64
	var savedScope string
	if json.Unmarshal(payload, &fields) != nil || len(fields) != 4 ||
		json.Unmarshal(fields[0], &savedID) != nil || savedID != cameraID ||
		json.Unmarshal(fields[1], &mediaURL) != nil || json.Unmarshal(fields[2], &host) != nil ||
		json.Unmarshal(fields[3], &savedScope) != nil || savedScope != scope || !validResourceURL(mediaURL, host) {
		return "", "", ErrInvalidResource
	}
	return mediaURL, host, nil
}

func scopeTTL(scope string) uint64 {
	if scope == LiveScope {
		return liveTTLSeconds
	}
	if len(scope) > len(archivePrefix)+19+1+5 {
		return 0
	}
	rest, ok := strings.CutPrefix(scope, archivePrefix)
	if !ok {
		return 0
	}
	startText, durationText, ok := strings.Cut(rest, ":")
	if !ok {
		return 0
	}
	start, errStart := strconv.ParseInt(startText, 10, 64)
	duration, errDuration := strconv.ParseInt(durationText, 10, 64)
	canonical, err := ArchiveScope(start, duration)
	if errStart != nil || errDuration != nil || err != nil || scope != canonical {
		return 0
	}
	return liveTTLSeconds + uint64(duration)
}

func validResourceURL(raw, host string) bool {
	if len(raw) > maxPayloadBytes || !utf8.ValidString(raw) || !validHost(host) || strings.ContainsAny(raw, "#\\") {
		return false
	}
	for _, r := range raw {
		// encoding/json substitutes RuneError for unpaired JSON surrogates.
		if r == utf8.RuneError || unicode.IsControl(r) || unicode.IsSpace(r) {
			return false
		}
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || strings.ContainsAny(u.Host, "[]") {
		return false
	}
	hostname := u.Hostname()
	for i := 0; i < len(hostname); i++ {
		if hostname[i] >= utf8.RuneSelf {
			return false
		}
	}
	if strings.ToLower(hostname) != host {
		return false
	}
	if strings.Contains(u.Host, ":") {
		port, err := strconv.ParseUint(u.Port(), 10, 16)
		if err != nil || port != 443 {
			return false
		}
	}
	// net/url validates path escapes but leaves the query unparsed. Check
	// escapes without normalizing the URL or interpreting query parameters.
	_, err = url.PathUnescape(u.RawQuery)
	return err == nil
}

func validHost(host string) bool {
	if len(host) > 253 || !strings.HasSuffix(host, ".ufanet.ru") {
		return false
	}
	for label := range strings.SplitSeq(host, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, c := range []byte(label) {
			if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
				return false
			}
		}
	}
	return true
}

// appendJSONString matches Python's compact json.dumps with ensure_ascii=True
// for validated fields (none may contain raw control characters).
func appendJSONString(dst []byte, field string) []byte {
	dst = append(dst, '"')
	for _, r := range field {
		switch {
		case r == '"' || r == '\\':
			dst = append(dst, '\\', byte(r))
		case r < 0x7f:
			dst = append(dst, byte(r))
		case r <= 0xffff:
			dst = appendHexEscape(dst, r)
		default:
			hi, lo := utf16.EncodeRune(r)
			dst = appendHexEscape(appendHexEscape(dst, hi), lo)
		}
	}
	return append(dst, '"')
}

func appendHexEscape(dst []byte, r rune) []byte {
	const hex = "0123456789abcdef"
	return append(dst, '\\', 'u', hex[r>>12], hex[r>>8&15], hex[r>>4&15], hex[r&15])
}
