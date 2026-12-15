package tuya

import (
	"context"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

func commandDevice() SwitchDevice {
	return SwitchDevice{Device: Device{ID: "test-device", Category: "kg"},
		Channels: []SwitchChannel{{Code: "switch_1"}, {Code: "switch_2"}}}
}

func TestSetSwitchChannelScope(t *testing.T) {
	client, err := NewClient(ClientConfig{Endpoint: "eu", AccessID: fakeAccessID, AccessSecret: fakeSecret}, testRoundTripper(func(*http.Request) (*http.Response, error) {
		t.Fatal("unexpected network request")
		return nil, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ id, category, code, listed string }{
		{"../other", "kg", "switch_1", "switch_1"},
		{"device", "other", "switch_1", "switch_1"},
		{"device", "kg", "switch_2", "switch_1"},
		{"device", "cz", "switch", "switch"},
		{"device", "kg", "switch_all", "switch_all"},
	} {
		d := SwitchDevice{Device: Device{ID: tc.id, Category: tc.category}, Channels: []SwitchChannel{{Code: tc.listed}}}
		if err := client.SetSwitchChannel(t.Context(), d, tc.code, true); err != ErrInvalidRequest {
			t.Errorf("%+v: %v", tc, err)
		}
	}
	d := commandDevice()
	d.SpecificationError = ErrInvalidResponse
	if err := client.SetSwitchChannel(t.Context(), d, "switch_1", true); err != ErrInvalidRequest {
		t.Errorf("incomplete inventory: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := client.SetSwitchChannel(ctx, commandDevice(), "switch_1", true); err != context.Canceled {
		t.Errorf("canceled: %v", err)
	}
}

func TestSetSwitchChannel(t *testing.T) {
	for _, tc := range []struct {
		name   string
		on     bool
		status int
		body   string
		want   error
	}{
		{"on", true, 200, `{"success":true,"result":true}`, nil},
		{"off", false, 200, `{"success":true,"result":true}`, nil},
		{"declined", false, 200, `{"success":true,"result":false}`, ErrCommandRejected},
		{"absent", true, 200, `{"success":true}`, ErrInvalidResponse},
		{"null", true, 200, `{"success":true,"result":null}`, ErrInvalidResponse},
		{"string", true, 200, `{"success":true,"result":"true"}`, ErrInvalidResponse},
		{"truncated", true, 200, `{"success":true,"result":true`, ErrInvalidResponse},
		{"token", true, 200, `{"success":false,"code":1010}`, &APIError{Code: 1010}},
		{"busy", true, 200, `{"success":false,"code":1199,"msg":"remote-secret"}`, &APIError{Code: 1199}},
		{"redirect", true, 307, "", ErrRedirect},
		{"gateway", true, 502, "", &StatusError{StatusCode: 502}},
		{"transport", true, 0, "", ErrTransport},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			client, err := NewClient(ClientConfig{Endpoint: "eu", AccessID: fakeAccessID, AccessSecret: fakeSecret}, testRoundTripper(func(r *http.Request) (*http.Response, error) {
				calls++
				if calls == 1 && r.Method == "GET" && r.URL.Path == tokenPath {
					return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(fakeTokenOK))}, nil
				}
				wantBody := `{"commands":[{"code":"switch_2","value":` + strconv.FormatBool(tc.on) + `}]}`
				want, err := SignRequest(Request{Method: "POST", Path: "/v1.0/devices/test-device/commands", Body: []byte(wantBody),
					AccessID: fakeAccessID, AccessSecret: fakeSecret, AccessToken: fakeToken, TimestampMS: r.Header.Get("t"), Nonce: r.Header.Get("nonce")})
				if err != nil || calls != 2 || r.Method != want.Method || r.URL.String() != "https://openapi.tuyaeu.com"+want.Target {
					t.Fatal("unexpected request or replay")
				}
				defer r.Body.Close()
				if body, err := io.ReadAll(r.Body); err != nil || string(body) != wantBody {
					t.Fatal("wrong command payload")
				}
				for k, v := range want.Headers {
					if r.Header.Get(k) != v {
						t.Fatalf("wrong %s header", k)
					}
				}
				if tc.status == 0 {
					return nil, errors.New("remote-secret")
				}
				return &http.Response{StatusCode: tc.status, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
			}))
			if err != nil {
				t.Fatal(err)
			}
			d := commandDevice()
			err = client.SetSwitchChannel(t.Context(), d, "switch_2", tc.on)
			if calls != 2 || !reflect.DeepEqual(err, tc.want) || !reflect.DeepEqual(d, commandDevice()) {
				t.Fatalf("calls=%d err=%v want=%v or changed inventory", calls, err, tc.want)
			}
		})
	}
}
