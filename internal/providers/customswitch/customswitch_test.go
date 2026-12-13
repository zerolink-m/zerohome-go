package customswitch

import (
	"strings"
	"testing"
)

const metadata = `{
 "on":{"request":{"url":"https://device.example/on","method":"POST","headers":{"Content-Type":"unused","X-Key":"test"},"body":"${literal}"},"response":{"path":"status://","map":{"202":1,"409":1,"200":0}}},
 "off":{"request":{"url":"https://device.example/off","method":"GET"}},
 "sync":{"request":{"url":"https://device.example/state","method":"GET"},"response":{"path":"json://body/result/items[id=2]/value","map":{"True":1,"False":0}}}
}`

func parse(t *testing.T, data string) *Config {
	t.Helper()
	config, err := Parse([]byte(data))
	if err != nil {
		t.Fatal(err)
	}
	return config
}

func TestTransitions(t *testing.T) {
	c := parse(t, metadata)
	if !c.SupportsSync() {
		t.Fatal("sync missing")
	}
	state := 0
	for _, tt := range []struct {
		action Action
		status int
		body   string
		want   int
		err    error
	}{
		{On, 200, "", 0, ErrMismatch},
		{On, 202, "", 1, nil},
		{Off, 302, "", 1, ErrReply},
		{Off, 204, "", 0, nil},
		{On, 409, "", 1, nil},
		{Sync, 200, `{"result":{"items":[0,{"id":1,"value":true},{"id":2,"value":false},{"id":2,"value":true}]}}`, 0, nil},
		{Sync, 200, `{"result":{"items":[{"id":"2","value":true}]}}`, 1, nil},
		{Sync, 200, `{"result":{"items":[{"id":2,"value":"other"}]}}`, 1, ErrReply},
		{Sync, 200, `{"result":{"items":[]}}`, 1, ErrReply},
		{Sync, 200, `{"result":{"items":{}}}`, 1, ErrReply},
		{Sync, 200, `{}`, 1, ErrReply},
		{Sync, 200, `{`, 1, ErrReply},
	} {
		step, err := c.Prepare(tt.action)
		if err != nil {
			t.Fatal(err)
		}
		state, err = step.Apply(state, Reply{Status: tt.status, Body: []byte(tt.body)})
		if state != tt.want || err != tt.err {
			t.Fatalf("%s %d: got (%d,%v), want (%d,%v)", tt.action, tt.status, state, err, tt.want, tt.err)
		}
	}
}

func TestRequest(t *testing.T) {
	c := parse(t, metadata)
	step, _ := c.Prepare(On)
	r := step.Request()
	if r.Method != "POST" || r.URL != "https://device.example/on" || r.Headers["content-type"] != "text/plain" || *r.Body != "${literal}" || r.ReadBody {
		t.Fatal("wrong on request")
	}
	*r.Body = "changed"
	delete(r.Headers, "x-key")
	if next := step.Request(); *next.Body != "${literal}" || next.Headers["x-key"] != "test" {
		t.Fatal("mutable config")
	}
	step, _ = c.Prepare(Sync)
	if !step.Request().ReadBody {
		t.Fatal("JSON requires a body")
	}
	step, _ = c.Prepare(Off)
	if r := step.Request(); r.Body != nil || r.ReadBody || r.Method != "GET" || !strings.HasSuffix(r.URL, "/off") {
		t.Fatal("wrong off request")
	}
}

func TestOptionalSync(t *testing.T) {
	prefix, _, _ := strings.Cut(metadata, `,
 "sync"`)
	c := parse(t, prefix+`}`)
	if c.SupportsSync() {
		t.Fatal("unexpected sync")
	}
	for _, a := range []Action{Sync, "toggle"} {
		if _, err := c.Prepare(a); err != ErrAction {
			t.Fatal(err)
		}
	}
}

func TestExtraction(t *testing.T) {
	for _, tt := range []struct {
		path, body, key string
		valid           bool
	}{
		{"header://X-State", "bad JSON", "yes", true},
		{"header://Missing", "", "", false},
		{"json://body", "null", "None", true},
		{"json://body", "1.0", "1.0", true},
		{"json://body", "1e-6", "1e-06", true},
		{"json://body", "9007199254740993", "9007199254740993", true},
		{"json://body/[active=True]/name", `[{"active":true,"name":"on"}]`, "on", true},
		{"json://body/x", `{"x":1,"x":0}`, "0", false},
		{"json://body", "true false", "True", false},
		{"json://body", strings.Repeat(" ", 4<<20) + "1", "1", false},
		{"json://body", strings.Repeat("[", 66) + strings.Repeat("]", 66), "", false},
	} {
		r := ruleForTest(t, tt.path, tt.key)
		step := Step{action: Sync, rule: r}
		got, err := step.Apply(0, Reply{Status: 200, Headers: map[string]string{"x-state": "yes"}, Body: []byte(tt.body)})
		if tt.valid && (got != 1 || err != nil) || !tt.valid && (got != 0 || err != ErrReply) {
			t.Fatalf("%s: %d %v", tt.path, got, err)
		}
	}
}

func ruleForTest(t *testing.T, path, key string) *rule {
	t.Helper()
	data := strings.Replace(metadata, "json://body/result/items[id=2]/value", path, 1)
	data = strings.Replace(data, `"True":1,"False":0`, `"`+key+`":1`, 1)
	return parse(t, data).steps[Sync].rule
}

func TestRejectInvalid(t *testing.T) {
	for _, tt := range [][2]string{
		{`"on"`, `"ON"`}, {`"off"`, `"off":{},"off"`}, {`"sync"`, `"exec"`}, {`"request"`, `"command":"x","request"`}, {`"POST"`, `"CONNECT"`},
		{`"headers":`, `"shell":`}, {`"X-Key"`, `"Host"`}, {`"X-Key"`, `"content-TYPE"`}, {`"test"`, `"x\r\ny"`}, {`"test"`, `null`}, {`${literal}`, strings.Repeat("x", 1025)},
		{`"True":1`, `"True":2`}, {`"True":1`, `"True":null`}, {`"True":1`, `"True":[]`}, {`"True":1`, `"True":true`},
		{`items[id=2]`, `items[0]`}, {`items[id=2]`, `items[id=2`}, {`json://body`, `eval://body`}, {`status://`, `header://`}, {`"response":{"path":"json`, `"unused":{"path":"json`},
	} {
		if _, err := Parse([]byte(strings.Replace(metadata, tt[0], tt[1], 1))); err != ErrConfig {
			t.Errorf("accepted %.50s", tt[1])
		}
	}
	for _, s := range []string{"file:///tmp/x", "http://", "http://user@device.example", "http://device.example#x", "http://device.example:65536", "http://device.example:0", "http://127.0.0.1", "http://[::1]", "http://10.0.0.1", "http://[::ffff:192.168.1.1]"} {
		if _, err := Parse([]byte(strings.Replace(metadata, "https://device.example/on", s, 1))); err == nil {
			t.Errorf("accepted %s", s)
		}
	}
	if _, err := Parse([]byte(metadata + strings.Repeat(" ", 64<<10))); err == nil {
		t.Fatal("accepted oversized configuration")
	}
}
