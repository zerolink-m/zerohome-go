package store

import (
	"encoding/json"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
)

// Creation is offline. Only canonical IPv4 literals are supported: accepting
// hostnames would require validating every DNS answer against owner policy.
func customSwitchTarget(raw string) (needsLocal, valid bool) {
	if !strings.HasPrefix(raw, "http://") && !strings.HasPrefix(raw, "https://") {
		return false, false
	}
	u, err := url.Parse(raw)
	if err != nil || u.User != nil || u.Fragment != "" {
		return false, false
	}
	host := u.Hostname()
	ip, err := netip.ParseAddr(host)
	if err != nil || !ip.Is4() || ip.IsMulticast() || ip.IsUnspecified() {
		return false, false
	}
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return false, false
		}
		host += ":" + port
	}
	if host != u.Host {
		return false, false
	}
	// IsGlobalUnicast alone also includes private, shared, documentation,
	// benchmarking and reserved IPv4 ranges.
	if !ip.IsGlobalUnicast() || ip.IsPrivate() {
		return true, true
	}
	for _, block := range []string{"0.0.0.0/8", "100.64.0.0/10", "192.0.0.0/24", "192.0.2.0/24", "192.88.99.0/24", "198.18.0.0/15", "198.51.100.0/24", "203.0.113.0/24", "240.0.0.0/4"} {
		if netip.MustParsePrefix(block).Contains(ip) {
			return true, true
		}
	}
	return false, true
}

func manualCustomMetadata(meta map[string]any) (map[string]any, bool, bool) {
	clean := map[string]any{"sync": nil}
	needsLocal := false
	for _, key := range []string{"on", "off", "sync"} {
		if key == "sync" && meta[key] == nil {
			continue
		}
		action, ok := meta[key].(map[string]any)
		if !ok {
			return nil, false, false
		}
		request, local, ok := manualCustomRequest(action["request"])
		if !ok {
			return nil, false, false
		}
		needsLocal = needsLocal || local
		var response any
		if action["response"] != nil || key == "sync" {
			response, ok = manualCustomResponse(action["response"])
			if !ok {
				return nil, false, false
			}
		}
		if _, present := action["response"]; len(action) > 2 || len(action) == 2 && !present {
			return nil, false, false
		}
		clean[key] = map[string]any{"request": request, "response": response}
	}
	_, sync := meta["sync"]
	return clean, needsLocal, len(meta) == 2 || len(meta) == 3 && sync
}

func manualCustomRequest(raw any) (map[string]any, bool, bool) {
	req, ok := raw.(map[string]any)
	if !ok || !switchText(req["url"], 1, 2048) {
		return nil, false, false
	}
	local, ok := customSwitchTarget(req["url"].(string))
	if !ok {
		return nil, false, false
	}
	switch req["method"] {
	case "GET", "POST", "PUT", "PATCH", "DELETE":
	default:
		return nil, false, false
	}
	clean := map[string]any{"headers": map[string]any{}, "body": nil}
	for k, v := range req {
		switch k {
		case "url", "method":
		case "headers":
			headers, ok := v.(map[string]any)
			if !ok || len(headers) > 20 {
				return nil, false, false
			}
			for _, header := range headers {
				if _, ok := header.(string); !ok {
					return nil, false, false
				}
			}
		case "body":
			if v != nil && !switchText(v, 0, 1024) {
				return nil, false, false
			}
		default:
			return nil, false, false
		}
		clean[k] = v
	}
	return clean, local, true
}

func manualCustomResponse(raw any) (map[string]any, bool) {
	res, ok := raw.(map[string]any)
	if !ok || len(res) != 2 || !switchText(res["path"], 1, 1024) {
		return nil, false
	}
	path := res["path"].(string)
	if path != "status://" && !strings.HasPrefix(path, "header://") && !strings.HasPrefix(path, "json://body") {
		return nil, false
	}
	values, ok := res["map"].(map[string]any)
	if !ok || len(values) > 64 {
		return nil, false
	}
	states := make(map[string]int, len(values))
	for k, v := range values {
		switch n := v.(type) {
		case json.Number:
			f, err := n.Float64()
			if err != nil || f != 0 && f != 1 {
				return nil, false
			}
			states[k] = int(f)
		case bool:
			states[k] = 0
			if n {
				states[k] = 1
			}
		default:
			return nil, false
		}
	}
	return map[string]any{"path": path, "map": states}, true
}
