package main

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/httpapi"
	"github.com/zerolink-m/zerohome-go/internal/providers/tuya"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

func TestTuyaSyncConfiguration(t *testing.T) {
	const on = tuyaSyncEnv + "=standalone-v1"
	const key = "ZEROHOME_CONNECTION_KEY_HEX="
	valid := []string{on, key + strings.Repeat("ab", 32)}
	for _, env := range [][]string{nil, {tuyaSyncEnv + "="}, {tuyaSyncEnv + "=0"}, valid[1:]} {
		if enabled, err := tuyaSyncRequested(env, "", false); enabled || err != nil {
			t.Fatalf("default must be off: %v", err)
		}
	}
	if enabled, err := tuyaSyncRequested(valid, "fixture", false); !enabled || err != nil {
		t.Fatal("valid opt-in refused", err)
	}
	for _, env := range [][]string{{tuyaSyncEnv + "=1"}, {tuyaSyncEnv + "=sensitive"}, {on}, {on, key + "ab"}, {on, key + strings.Repeat("zz", 32)}} {
		if enabled, err := tuyaSyncRequested(env, "fixture", false); enabled || err == nil || strings.Contains(err.Error(), "sensitive") || strings.Contains(err.Error(), "zz") {
			t.Fatal("unsafe configuration handling")
		}
	}
	for _, option := range []string{stagingCLIEnableEnv, stagingClusterEnableEnv, "ZEROHOME_MEDIA_WORKER", "ZEROHOME_NODE_ID", "ZEROHOME_CLUSTER", "ZEROHOME_TUYA_HOST", switchDeleteEnv, connectionDeleteEnv, motionEventDeleteEnv, "ZEROHOME_ALLOW_QUIESCENT_USER_DELETE", "ZEROHOME_ALLOW_QUIESCENT_CAMERA_DELETE"} {
		if enabled, err := tuyaSyncRequested(append(valid, option+"=1"), "fixture", false); enabled || err == nil {
			t.Errorf("accepted %s", option)
		}
	}
	t.Setenv(tuyaSyncEnv, "standalone-v1")
	t.Setenv("ZEROHOME_CONNECTION_KEY_HEX", strings.Repeat("ab", 32))
	if _, _, err := configure("", ""); err == nil || !strings.Contains(err.Error(), "ZEROHOME_MYSQL_DSN") {
		t.Fatalf("missing DSN: %v", err)
	}
	if _, _, err := configure("", "fixture-sensitive"); err == nil || strings.Contains(err.Error(), "sensitive") {
		t.Fatal("invalid DSN accepted or leaked")
	}
	if _, _, _, _, err := configureService(t.Context(), "", "fixture", &stagingCLIConfig{}, nil); err == nil || !strings.Contains(err.Error(), "standalone") {
		t.Fatal("accepted staging runtime")
	}
	for _, name := range []string{stagingClusterEnableEnv, stagingCLIEnableEnv, "ZEROHOME_MEDIA_WORKER"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, "1")
			if err := run(); err == nil || !strings.Contains(err.Error(), "standalone") {
				t.Fatal("expected refusal before dispatch", err)
			}
		})
	}
}

func TestTuyaManualRoute(t *testing.T) {
	fake := motionRoundTrip(func(*http.Request) (*http.Response, error) {
		t.Fatal("unexpected automatic or unauthenticated sync")
		return nil, nil
	})
	for _, tc := range []struct {
		cloud  tuyaTransport
		status int
	}{{nil, 404}, {tuyaTransport{"openapi.tuyaeu.com": fake}, 401}} {
		h, err := httpapi.NewWithAccountsAndMedia("", ordinaryRepository(store.Store{}, tc.cloud), httpapi.AuthConfig{}, httpapi.MediaConfig{})
		if err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/v1/connections/7/sync", nil))
		if w.Code != tc.status {
			t.Fatalf("got %d, want %d", w.Code, tc.status)
		}
	}
}

func TestTuyaTransportPolicy(t *testing.T) {
	pools := newTuyaTransport()
	defer pools.closeIdleConnections()
	if len(pools) != 7 {
		t.Fatal("unexpected host count")
	}
	for host, rt := range pools {
		tr := rt.(*http.Transport)
		cfg := tr.TLSClientConfig
		if tr.Proxy != nil || tr.DialContext == nil || cfg.InsecureSkipVerify || cfg.ServerName != host || cfg.MinVersion < tls.VersionTLS12 || tr.ResponseHeaderTimeout <= 0 || tr.TLSHandshakeTimeout <= 0 || tr.MaxResponseHeaderBytes <= 0 {
			t.Fatal("unsafe pool", host)
		}
		pools[host] = motionRoundTrip(func(*http.Request) (*http.Response, error) {
			t.Fatal("untrusted request reached transport")
			return nil, nil
		})
	}
	for _, target := range []string{"http://openapi.tuyaeu.com", "https://openapi.tuyaeu.com:443", "https://openapi.tuyaeu.com.invalid", "https://user@openapi.tuyaeu.com", "https://localhost", "https://openapi.tuyaeu.com"} {
		req, err := http.NewRequest(http.MethodGet, target, nil)
		if err != nil {
			t.Fatal(err)
		}
		if target == "https://openapi.tuyaeu.com" {
			req.Host = "other.invalid"
		}
		if _, err := pools.RoundTrip(req); err != tuya.ErrInvalidRequest {
			t.Fatal("accepted unsafe request")
		}
	}
}

func TestTuyaTransportExchange(t *testing.T) {
	const host = "openapi.tuyaeu.com"
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	pools := tuyaTransport{host: motionRoundTrip(func(r *http.Request) (*http.Response, error) {
		calls++
		if until, ok := r.Context().Deadline(); !ok || time.Until(until) > 15*time.Second {
			t.Fatal("missing request bound")
		}
		switch calls {
		case 1:
			return &http.Response{StatusCode: 302, Header: http.Header{"Location": {"https://other.invalid/sensitive"}}, Body: io.NopCloser(strings.NewReader("sensitive"))}, nil
		case 2:
			cancel()
			return nil, errors.New("sensitive")
		default:
			t.Fatal("unexpected retry or redirect")
			return nil, nil
		}
	})}
	client, err := tuya.NewClient(tuya.ClientConfig{Endpoint: "eu", AccessID: "synthetic", AccessSecret: "fixture"}, pools)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.DiscoverSwitches(ctx, "fixture"); !errors.Is(err, tuya.ErrRedirect) || calls != 1 {
		t.Fatal("redirect not refused", err)
	}
	if _, err := client.DiscoverSwitches(ctx, "fixture"); !errors.Is(err, context.Canceled) || calls != 2 {
		t.Fatal("cancellation lost", err)
	}
	pools[host] = motionRoundTrip(func(*http.Request) (*http.Response, error) { return nil, errors.New("sensitive") })
	req, _ := http.NewRequest(http.MethodGet, "https://"+host, nil)
	if _, err := pools.RoundTrip(req); err != tuya.ErrTransport {
		t.Fatal("unredacted error")
	}
}
