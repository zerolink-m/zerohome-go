package tuya

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
)

func catalogClient(t *testing.T, reply func(string) string) *Client {
	t.Helper()
	client, err := NewClient(ClientConfig{Endpoint: "eu", AccessID: fakeAccessID, AccessSecret: fakeSecret}, testRoundTripper(func(r *http.Request) (*http.Response, error) {
		if r.Method != "GET" || r.URL.Scheme != "https" || r.URL.Host != "openapi.tuyaeu.com" || r.Header.Get("sign") == "" || r.Header.Get("client_id") != fakeAccessID {
			t.Fatal("unsigned request or unexpected destination")
		}
		body := fakeTokenOK
		if r.URL.Path != tokenPath {
			if r.Header.Get("access_token") != fakeToken {
				t.Fatal("missing project token")
			}
			result := reply(r.URL.RequestURI())
			if result == "reject" {
				body = `{"success":false,"code":400,"msg":"private-provider-message"}`
			} else {
				body = `{"success":true,"result":` + result + `}`
			}
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestDiscoverSwitches(t *testing.T) {
	const functions = `{"functions":[{"code":"switch_9","type":"Boolean"},{"code":"switch_1","type":"Boolean"},{"code":"switch_9","type":"Boolean"},{"code":"switch","type":"Boolean"},{"code":"switch_usb1","type":"Boolean"},{"code":"switch_2","type":"Integer"},{"code":"switch_3","type":"bool"}],"status":[{"code":"switch_8","type":"Boolean"}]}`
	steps := []struct{ target, result string }{
		{"/v1.0/users/u/devices?page_size=50", `{"devices":[{"id":"a","uid":"u","category":"kg"},{"id":"skip","category":"camera"}],"last_row_key":"a+&/="}`},
		{"/v1.0/users/u/devices?last_row_key=a%2B%26%2F%3D&page_size=50", `{"devices":[{"id":"a","name":"Desk","category":"kg","online":true},{"id":"b","category":"cz"},{"id":"c","category":"kg","name":"Lamp"},{"id":"none","category":"kg"}],"has_more":false,"last_row_key":"ignored"}`},
		{"/v1.0/devices/a/specifications", functions},
		{"/v1.0/devices/a/status", `[{"code":"switch_9","value":false},{"code":"switch_1","value":true},{"code":"switch_9","value":"true"}]`},
		{"/v1.0/devices/b/specifications", functions},
		{"/v1.0/devices/b/status", `[{"code":"switch_9","value":false},{"code":"switch_1","value":1},{"code":"switch","value":true}]`},
		{"/v1.0/devices/c/specifications", `{"functions":[{"code":"switch_4","type":"Boolean"}]}`},
		{"/v1.0/devices/c/status", `[{"code":"switch_4","value":false}]`},
		{"/v1.0/devices/none/specifications", `{"functions":[]}`},
	}
	client := catalogClient(t, func(target string) string {
		if len(steps) == 0 || target != steps[0].target {
			t.Fatalf("unexpected target %s", target)
		}
		result := steps[0].result
		steps = steps[1:]
		return result
	})
	got, err := client.DiscoverSwitches(t.Context(), "u")
	if err != nil || len(steps) != 0 || len(got) != 3 {
		t.Fatalf("devices=%+v remaining=%d err=%v", got, len(steps), err)
	}
	a, b, c := got[0], got[1], got[2]
	if !a.Online || a.On == nil || !*a.On || a.StatusError != nil || len(a.Channels) != 2 || a.Channels[0].Code != "switch_9" || a.Channels[0].Name != "Desk — 1" || *a.Channels[0].On || a.Channels[1].Name != "Desk — 2" || !*a.Channels[1].On {
		t.Fatalf("incorrect ordered channels: %+v", a)
	}
	if b.On != nil || b.StatusError != ErrIncompleteStatus || b.Channels[1].On != nil || *b.Channels[0].On {
		t.Fatalf("unknown treated as off: %+v", b)
	}
	if c.On == nil || *c.On || c.Channels[0].Name != "Lamp" || c.StatusError != nil {
		t.Fatalf("wrong single channel: %+v", c)
	}
}

func TestCatalogAccountIsolation(t *testing.T) {
	client := catalogClient(t, func(target string) string {
		switch target {
		case "/v1.0/users/first/devices?page_size=50":
			return `[{"id":"same","uid":"first","name":"A","local_key":"private"}]`
		case "/v1.0/users/second/devices?page_size=50":
			return `[{"id":"same","uid":"second","name":"B"}]`
		default:
			t.Fatal("unexpected account or detail request")
			return ""
		}
	})
	for _, uid := range []string{"", "..", "a/b", "a%2fb", "a?query", "https://example.invalid", "a\n"} {
		if _, err := client.ListUserDevices(t.Context(), uid); err != ErrInvalidRequest {
			t.Fatal("unsafe UID accepted")
		}
	}
	first, err := client.ListUserDevices(t.Context(), "first")
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.ListUserDevices(t.Context(), "second")
	if err != nil || len(first) != 1 || len(second) != 1 || first[0].Name != "A" || second[0].Name != "B" || strings.Contains(fmt.Sprint(first), "private") {
		t.Fatal("account data mixed or sensitive field retained")
	}
}

func TestCatalogRejectsPartialOrUntrustedLists(t *testing.T) {
	for _, result := range []string{`null`, `{}`, `{"devices":null}`, `{"devices":[],"has_more":true}`, `{"devices":[],"last_row_key":"private"}`, `{"devices":[],"last_row_key":42}`, `{"devices":[],"has_more":"false"}`, `[{"id":"../private"}]`, `[{"id":"private","uid":"other","category":"kg"}]`, `[{"id":"private","category":123}]`, `reject`} {
		calls := 0
		client := catalogClient(t, func(target string) string {
			calls++
			if calls == 1 {
				return `{"devices":[{"id":"a","category":"kg"}],"has_more":true,"last_row_key":"private"}`
			}
			if calls > 2 {
				t.Fatal("followed invalid page or fetched details")
			}
			return result
		})
		got, err := client.DiscoverSwitches(t.Context(), "private")
		if got != nil || err == nil || strings.Contains(err.Error(), "private") || calls != 2 {
			t.Fatalf("unsafe failure for %s: %v", result, err)
		}
	}
}

func TestCatalogPaginationBounds(t *testing.T) {
	for _, limit := range []int{3, maxDevicePages} {
		calls := 0
		client := catalogClient(t, func(string) string {
			calls++
			if calls > limit {
				t.Fatal("pagination exceeded limit")
			}
			cursor := calls
			if limit == 3 && calls == 3 {
				cursor = 1
			}
			return fmt.Sprintf(`{"devices":[{"id":"d%d"}],"last_row_key":"key%d"}`, calls, cursor)
		})
		if got, err := client.ListUserDevices(t.Context(), "u"); got != nil || err != ErrIncompleteCatalog || calls != limit {
			t.Fatalf("calls=%d err=%v", calls, err)
		}
	}
	client := catalogClient(t, func(string) string { return `[` + strings.Repeat(`{"id":"a"},`, maxDevices) + `{"id":"b"}]` })
	if _, err := client.ListUserDevices(t.Context(), "u"); err != ErrIncompleteCatalog {
		t.Fatal("row bound not enforced")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := client.ListUserDevices(ctx, "u"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestDiscoveryPreservesFailuresAndPartialOn(t *testing.T) {
	client := catalogClient(t, func(target string) string {
		switch target {
		case "/v1.0/users/u/devices?page_size=50":
			return `[{"id":"bad","category":"kg"},{"id":"offline","category":"cz"},{"id":"partial","category":"kg"}]`
		case "/v1.0/devices/bad/specifications", "/v1.0/devices/offline/status":
			return `reject`
		case "/v1.0/devices/offline/specifications", "/v1.0/devices/partial/specifications":
			return `{"functions":[{"code":"switch_1","type":"Boolean"},{"code":"switch_2","type":"Boolean"}]}`
		case "/v1.0/devices/partial/status":
			return `[{"code":"switch_2","value":true}]`
		default:
			t.Fatal("unexpected detail request")
			return ""
		}
	})
	got, err := client.DiscoverSwitches(t.Context(), "u")
	if err != nil || len(got) != 3 || got[0].SpecificationError == nil || got[1].StatusError == nil || got[1].On != nil || len(got[1].Channels) != 2 || got[1].Channels[0].On != nil || strings.Contains(fmt.Sprint(got), "private") {
		t.Fatalf("device errors not preserved: %+v %v", got, err)
	}
	if got[2].StatusError != ErrIncompleteStatus || got[2].On == nil || !*got[2].On {
		t.Fatal("true must dominate unknown")
	}
}
