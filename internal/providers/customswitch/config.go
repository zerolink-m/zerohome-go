// Package customswitch parses inert switch metadata and evaluates supplied
// replies. It never resolves hosts or sends requests. Parsed URLs are not an
// authorization to connect; any future transport must independently scope them.
package customswitch

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

var ErrConfig = errors.New("invalid custom switch configuration")

// Request describes one action. A non-nil Body implies text/plain, even when empty.
type Request struct {
	Method, URL string
	Headers     map[string]string
	Body        *string
	ReadBody    bool
}

type Action string

const (
	On   Action = "on"
	Off  Action = "off"
	Sync Action = "sync"
)

type Config struct{ steps map[Action]Step }

// Parse accepts the control_metadata object, not the surrounding switch record.
func Parse(data []byte) (*Config, error) {
	if len(data) > 64<<10 {
		return nil, ErrConfig
	}
	raw, ok := decode(data, 2048)
	if !ok {
		return nil, ErrConfig
	}
	root := object(raw, "on", "off", "sync")
	c := &Config{steps: make(map[Action]Step)}
	for _, a := range []Action{On, Off, Sync} {
		v := root[string(a)]
		if a == Sync && v == nil {
			continue
		}
		obj := object(v, "request", "response")
		req, ok := parseRequest(obj["request"])
		if !ok {
			return nil, ErrConfig
		}
		step := Step{action: a, request: req}
		if obj["response"] != nil || a == Sync {
			rule, ok := parseRule(obj["response"])
			if !ok {
				return nil, ErrConfig
			}
			step.rule = rule
			step.request.ReadBody = rule.source == "json"
		}
		c.steps[a] = step
	}
	return c, nil
}

func object(v any, allowed ...string) map[string]any {
	m, _ := v.(map[string]any)
	for k := range m {
		if !slices.Contains(allowed, k) {
			return nil
		}
	}
	return m
}

func parseRequest(v any) (Request, bool) {
	m := object(v, "method", "url", "body", "headers")
	var r Request
	r.Method, _ = m["method"].(string)
	switch r.Method {
	case "GET", "POST", "PUT", "PATCH", "DELETE":
	default:
		return Request{}, false
	}
	r.URL, _ = m["url"].(string)
	if !validURL(r.URL) {
		return Request{}, false
	}
	r.Headers = make(map[string]string)
	if raw, present := m["headers"]; present {
		headers, ok := raw.(map[string]any)
		if !ok || len(headers) > 20 {
			return Request{}, false
		}
		for k, v := range headers {
			s, ok := v.(string)
			if !ok || !headerName(k) || len(s) > 4096 || strings.IndexFunc(s, func(r rune) bool { return r < 32 || r == 127 }) >= 0 {
				return Request{}, false
			}
			k = strings.ToLower(k)
			switch k {
			case "host", "content-length", "transfer-encoding", "connection", "upgrade", "te", "trailer", "proxy-authorization", "proxy-connection", "expect":
				return Request{}, false
			}
			if _, dup := r.Headers[k]; dup {
				return Request{}, false
			}
			r.Headers[k] = s
		}
	}
	if m["body"] != nil {
		s, ok := m["body"].(string)
		if !ok || utf8.RuneCountInString(s) > 1024 {
			return Request{}, false
		}
		r.Body = &s
		r.Headers["content-type"] = "text/plain"
	}
	return r, true
}

func validURL(s string) bool {
	if len(s) > 2048 || !(strings.HasPrefix(s, "http://") || strings.HasPrefix(s, "https://")) || strings.ContainsAny(s, "# \\") {
		return false
	}
	u, err := url.Parse(s)
	if err != nil || u.User != nil || u.Hostname() == "" || strings.HasSuffix(u.Host, ":") {
		return false
	}
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return false
		}
	}
	if ip, err := netip.ParseAddr(u.Hostname()); err == nil {
		ip = ip.Unmap()
		return ip.IsGlobalUnicast() && !ip.IsPrivate() && ip.Zone() == ""
	}
	host := strings.ToLower(u.Hostname())
	if len(host) > 253 || strings.ContainsAny(u.Host, "[]") || host == "localhost" || strings.HasSuffix(host, ".localhost") || strings.Trim(host, "0123456789.") == "" {
		return false
	}
	for _, label := range strings.Split(host, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' || strings.Trim(label, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-") != "" {
			return false
		}
	}
	return true
}

func headerName(s string) bool {
	return len(s) > 0 && len(s) <= 128 && strings.Trim(s, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789!#$%&'*+-.^_`|~") == ""
}

// Decode with exact field names, unique object keys and a bounded tree, even
// for unselected branches of a device reply. Keep integer spelling intact.
func decode(data []byte, budget int) (any, bool) {
	if !utf8.Valid(data) || !json.Valid(data) {
		return nil, false
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	var read func(int) (any, bool)
	read = func(depth int) (any, bool) {
		budget--
		if depth > 64 || budget < 0 {
			return nil, false
		}
		tok, err := d.Token()
		if err != nil {
			return nil, false
		}
		switch tok {
		case json.Delim('{'):
			m := make(map[string]any)
			for d.More() {
				key, _ := d.Token()
				k := key.(string)
				if _, dup := m[k]; dup {
					return nil, false
				}
				v, ok := read(depth + 1)
				if !ok {
					return nil, false
				}
				m[k] = v
			}
			_, err = d.Token()
			return m, err == nil
		case json.Delim('['):
			var values []any
			for d.More() {
				v, ok := read(depth + 1)
				if !ok {
					return nil, false
				}
				values = append(values, v)
			}
			_, err = d.Token()
			return values, err == nil
		default:
			return tok, true
		}
	}
	return read(0)
}
