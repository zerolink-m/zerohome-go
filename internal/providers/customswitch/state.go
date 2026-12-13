package customswitch

import (
	"encoding/json"
	"errors"
	"maps"
	"strconv"
	"strings"
)

var (
	ErrAction   = errors.New("custom switch action unavailable")
	ErrReply    = errors.New("invalid or unmapped custom switch reply")
	ErrMismatch = errors.New("custom switch did not confirm requested state")
)

type Reply struct {
	Status  int
	Headers map[string]string
	Body    []byte
}

// Step binds a request to the action and response rule that produced it.
type Step struct {
	action  Action
	request Request
	rule    *rule
}

func (c *Config) SupportsSync() bool { _, ok := c.steps[Sync]; return ok }

func (c *Config) Prepare(action Action) (Step, error) {
	step, ok := c.steps[action]
	if !ok {
		return Step{}, ErrAction
	}
	return step, nil
}

func (s Step) Request() Request {
	r := s.request
	r.Headers = maps.Clone(r.Headers)
	if r.Body != nil {
		body := *r.Body
		r.Body = &body
	}
	return r
}

// Apply returns the confirmed next state, retaining previous on any failure.
// An explicit mapping replaces (rather than supplements) the default 2xx test.
func (s Step) Apply(previous int, reply Reply) (int, error) {
	if s.action == "" {
		return previous, ErrAction
	}
	if reply.Status < 100 || reply.Status > 599 {
		return previous, ErrReply
	}
	desired := 0
	if s.action == On {
		desired = 1
	}
	if s.rule == nil {
		if reply.Status < 200 || reply.Status >= 300 {
			return previous, ErrReply
		}
		return desired, nil
	}
	raw, ok := s.rule.extract(reply)
	state, mapped := s.rule.states[raw]
	if !ok || !mapped {
		return previous, ErrReply
	}
	if s.action != Sync && state != desired {
		return previous, ErrMismatch
	}
	return state, nil
}

type rule struct {
	source, header string
	path           []segment
	states         map[string]int
}

type segment struct{ key, filter, expected string }

func parseRule(v any) (*rule, bool) {
	m := object(v, "path", "map")
	path, _ := m["path"].(string)
	values, _ := m["map"].(map[string]any)
	if len(path) > 1024 || len(values) == 0 || len(values) > 64 {
		return nil, false
	}
	r := &rule{states: make(map[string]int)}
	for key, v := range values {
		switch v {
		case json.Number("0"):
			r.states[key] = 0
		case json.Number("1"):
			r.states[key] = 1
		default:
			return nil, false
		}
	}
	switch {
	case path == "status://":
		r.source = "status"
	case strings.HasPrefix(path, "header://"):
		r.source = "header"
		r.header = strings.TrimPrefix(path, "header://")
		if !headerName(r.header) {
			return nil, false
		}
	case path == "json://body" || strings.HasPrefix(path, "json://body/") || strings.HasPrefix(path, "json://body["):
		r.source = "json"
		for _, part := range strings.Split(strings.TrimPrefix(path, "json://body"), "/") {
			if part == "" {
				continue
			}
			key, expr, filtered := strings.Cut(part, "[")
			if strings.Contains(key, "]") || len(r.path) >= 64 {
				return nil, false
			}
			seg := segment{key: key}
			if filtered {
				expr, ok := strings.CutSuffix(expr, "]")
				if !ok || strings.ContainsAny(expr, "[]") {
					return nil, false
				}
				seg.filter, seg.expected, ok = strings.Cut(expr, "=")
				if !ok || seg.filter == "" {
					return nil, false
				}
			}
			r.path = append(r.path, seg)
		}
	default:
		return nil, false
	}
	return r, true
}

func (r *rule) extract(reply Reply) (string, bool) {
	switch r.source {
	case "status":
		return strconv.Itoa(reply.Status), true
	case "header":
		if len(reply.Headers) > 256 {
			return "", false
		}
		var value string
		found := false
		for name, v := range reply.Headers {
			if len(name) <= 128 && strings.EqualFold(name, r.header) {
				if found || len(v) > 64<<10 {
					return "", false
				}
				value, found = v, true
			}
		}
		return value, found
	}
	if len(reply.Body) > 4<<20 {
		return "", false
	}
	value, ok := decode(reply.Body, 100000)
	if !ok {
		return "", false
	}
	for _, seg := range r.path {
		if seg.key != "" {
			obj, _ := value.(map[string]any)
			value, ok = obj[seg.key]
			if !ok {
				return "", false
			}
		}
		if seg.filter != "" {
			items, _ := value.([]any)
			found := false
			for _, item := range items {
				obj, _ := item.(map[string]any)
				if obj == nil {
					continue
				}
				text, valid := scalar(obj[seg.filter])
				if valid && text == seg.expected {
					value = obj
					found = true
					break
				}
			}
			if !found {
				return "", false
			}
		}
	}
	return scalar(value)
}

// Match Python str() for JSON scalars, including booleans and integral floats.
func scalar(v any) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, true
	case nil:
		return "None", true
	case bool:
		if x {
			return "True", true
		}
		return "False", true
	case json.Number:
		if x == "-0" {
			return "0", true
		}
		if !strings.ContainsAny(string(x), ".eE") {
			return string(x), true
		}
		f, err := x.Float64()
		if err != nil {
			return "", false
		}
		if f >= 1e16 || f <= -1e16 || (f != 0 && f < 1e-4 && f > -1e-4) {
			return strconv.FormatFloat(f, 'e', -1, 64), true
		}
		text := strconv.FormatFloat(f, 'f', -1, 64)
		if !strings.Contains(text, ".") {
			text += ".0"
		}
		return text, true
	}
	return "", false
}
