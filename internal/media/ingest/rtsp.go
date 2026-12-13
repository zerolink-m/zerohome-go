package ingest

import (
	"errors"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"unicode"
)

var ErrInvalidRTSPSource = errors.New("invalid RTSP camera source")

// RTSPSource builds a URL from separate source fields. It intentionally does
// not accept an input URL or FFmpeg options in Address. The result contains
// credentials and must never appear in application logs or responses.
func RTSPSource(address string, port int, path, username, password string) (string, error) {
	if address == "" || port < 1 || port > 65535 || strings.ContainsAny(address, "/@?#\\") || strings.ContainsFunc(address, badURLRune) {
		return "", ErrInvalidRTSPSource
	}
	host := address
	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = host[1 : len(host)-1]
	}
	if strings.ContainsAny(host, ":[]%") {
		ip, err := netip.ParseAddr(host)
		if err != nil || !ip.Is6() {
			return "", ErrInvalidRTSPSource
		}
	}
	if strings.ContainsFunc(path, badURLRune) || strings.ContainsAny(path, "#\\") {
		return "", ErrInvalidRTSPSource
	}
	if path != "" && !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	// Parse and validate the absolute RTSP path, without interpreting a second
	// authority or allowing raw spaces, flags, fragments or invalid escapes.
	target := &url.URL{Scheme: "rtsp", Host: net.JoinHostPort(host, strconv.Itoa(port)), User: url.UserPassword(username, password)}
	if path != "" {
		p, err := url.ParseRequestURI(path)
		if err != nil || p.IsAbs() || p.Host != "" {
			return "", ErrInvalidRTSPSource
		}
		target.Path, target.RawPath, target.RawQuery, target.ForceQuery = p.Path, p.RawPath, p.RawQuery, p.ForceQuery
	}
	return target.String(), nil
}

func badURLRune(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }
