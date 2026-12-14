package main

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"testing"

	"github.com/zerolink-m/zerohome-go/internal/httpapi"
	"github.com/zerolink-m/zerohome-go/internal/media/motionstore"
)

func TestMotionS3Config(t *testing.T) {
	t.Setenv(motionRootEnv, "")
	values := map[string]string{"ENABLED": "1", "ENDPOINT": "https://store.invalid", "BUCKET": "photos", "REGION": "test-region", "ACCESS_KEY": "fixture-access", "SECRET_KEY": "fixture-secret"}
	for key, value := range values {
		t.Setenv(motionS3Prefix+key, value)
	}
	var media httpapi.MediaConfig
	closeMotion, err := configureMotion(&media, "fixture", false)
	if err != nil {
		t.Fatal(err)
	}
	defer closeMotion()
	if _, ok := media.MotionPhotoStore.(*motionstore.S3); !ok || media.MotionPhotoLegacyStore != nil {
		t.Fatal("expected scoped S3 only")
	}
	if _, _, err := configure("", ""); err == nil || !strings.Contains(err.Error(), "ZEROHOME_MYSQL_DSN") {
		t.Fatal("missing database accepted")
	}
	if _, _, _, _, err := configureService(t.Context(), "", "fixture", &stagingCLIConfig{}, nil); err == nil || !strings.Contains(err.Error(), "staging") {
		t.Fatal("staging accepted S3")
	}
	for _, key := range []string{stagingCLIEnableEnv, stagingClusterEnableEnv} {
		t.Run(key, func(t *testing.T) {
			t.Setenv(key, "1")
			if err := run(); err == nil || err.Error() != "staging disallows motion S3 configuration" {
				t.Fatal("missing early staging rejection")
			}
		})
	}
	t.Run("exclusive", func(t *testing.T) {
		t.Setenv(motionRootEnv, "fixture-root")
		if _, _, err := configure("", "fixture"); err == nil || !strings.Contains(err.Error(), "mutually exclusive") {
			t.Fatal("mixed roots accepted")
		}
	})
	invalid := func(key, value string) {
		t.Helper()
		t.Setenv(motionS3Prefix+key, value)
		if _, _, err := configure("", "fixture"); err != motionstore.ErrInvalidS3Config {
			t.Fatal("expected redacted config error for", key)
		}
		t.Setenv(motionS3Prefix+key, values[key])
	}
	for key := range values {
		invalid(key, "")
	}
	invalid("ENABLED", "true")
	invalid("BUCKET", "../private")
	invalid("SECRET_KEY", "fixture-secret\n")
	for _, endpoint := range []string{"http://store.invalid", "https://fixture-secret@store.invalid", "https://127.0.0.1", "https://[::1]", "https://localhost", "https://store.invalid:8443", "https://store.invalid/path", "https://store.invalid?fixture-secret", "https://store.invalid#x"} {
		invalid("ENDPOINT", endpoint)
	}
}

func TestMotionEgress(t *testing.T) {
	answers := []netip.Addr{netip.MustParseAddr("8.8.8.8")}
	lookups, dials := 0, 0
	tr := motionTransport("store.invalid", func(_ context.Context, network, host string) ([]netip.Addr, error) {
		lookups++
		if network != "ip4" || host != "store.invalid." {
			t.Fatal("unexpected lookup")
		}
		return answers, nil
	}, func(_ context.Context, network, addr string) (net.Conn, error) {
		dials++
		if network != "tcp4" || addr != "8.8.8.8:443" {
			t.Fatal("expected pinned address")
		}
		return nil, io.EOF
	})
	if tr.Proxy != nil || tr.TLSClientConfig != nil || tr.DialTLSContext != nil {
		t.Fatal("expected direct default TLS verification")
	}
	for _, addr := range []string{"other.invalid:443", "store.invalid:80"} {
		if _, err := tr.DialContext(t.Context(), "tcp", addr); err == nil || lookups != 0 {
			t.Fatal("untrusted destination")
		}
	}
	for _, bad := range []string{"0.0.0.0", "127.0.0.1", "10.0.0.1", "::ffff:192.168.1.1", "169.254.169.254", "100.100.100.200", "168.63.129.16", "::1", "198.18.0.1", "224.0.0.1", "240.0.0.1"} {
		answers = append(answers[:1], netip.MustParseAddr(bad))
		if _, err := tr.DialContext(t.Context(), "tcp", "store.invalid:443"); err == nil || dials != 0 {
			t.Fatal("unsafe mixed answer", bad)
		}
	}
	answers = answers[:1]
	if _, err := tr.DialContext(t.Context(), "tcp", "store.invalid:443"); err != io.EOF || dials != 1 {
		t.Fatal("expected one injected dial")
	}
}

type motionRoundTrip func(*http.Request) (*http.Response, error)

func (f motionRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestMotionReadTransport(t *testing.T) {
	calls := 0
	tr := motionReadTransport{"store.invalid", motionRoundTrip(func(r *http.Request) (*http.Response, error) {
		calls++
		if r.URL.String() != "https://store.invalid/photos/motion/7/photo.jpg" || r.Header.Get("Authorization") == "" {
			t.Fatal("unexpected signed request")
		}
		return &http.Response{StatusCode: 302, Header: http.Header{"Location": {"https://other.invalid"}}, Body: io.NopCloser(strings.NewReader("fixture-secret"))}, nil
	})}
	s, err := motionstore.OpenS3("https://store.invalid", "photos", "fixture-access", "fixture-secret", "test-region", 8<<20, tr)
	if err != nil {
		t.Fatal(err)
	}
	const key = "motion/7/photo.jpg"
	if err := s.Delete(key); err == nil || calls != 0 {
		t.Fatal("write reached transport")
	}
	if _, err := s.GetScoped(8, key); err == nil || calls != 0 {
		t.Fatal("cross-camera request")
	}
	if _, err := s.GetScoped(7, key); !errors.Is(err, motionstore.ErrS3Request) || strings.Contains(err.Error(), "fixture") || calls != 1 {
		t.Fatal("redirect not rejected safely")
	}
}
