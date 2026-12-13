package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/httpapi"
	"github.com/zerolink-m/zerohome-go/internal/media/motionstore"
)

const motionRootEnv = "ZEROHOME_MOTION_ROOT"
const motionS3Prefix = "ZEROHOME_MOTION_S3_"

func motionS3Configured(env []string) bool {
	for _, entry := range env {
		if strings.HasPrefix(entry, motionS3Prefix) {
			return true
		}
	}
	return false
}

func configureMotion(media *httpapi.MediaConfig, dsn string, staging bool) (func(), error) {
	root := os.Getenv(motionRootEnv)
	s3 := motionS3Configured(os.Environ())
	if !s3 && root == "" {
		return func() {}, nil
	}
	if staging {
		return nil, errors.New("staging disallows motion storage configuration")
	}
	if s3 && root != "" {
		return nil, errors.New(motionRootEnv + " and motion S3 configuration are mutually exclusive")
	}
	if dsn == "" {
		return nil, errors.New("motion photo delivery requires ZEROHOME_MYSQL_DSN")
	}
	if !s3 {
		local, err := openMotionRoot(root)
		if err != nil {
			return nil, err
		}
		media.MotionPhotoStore, media.MotionPhotoLegacyStore = local, local
		return func() { _ = local.Close() }, nil
	}

	get := func(key string) string { return os.Getenv(motionS3Prefix + key) }
	endpoint := get("ENDPOINT")
	host, ok := strings.CutPrefix(endpoint, "https://")
	if get("ENABLED") != "1" || !ok || len(host) > 253 || !motionDNSName.MatchString(host) || strings.HasSuffix(host, ".localhost") {
		return nil, motionstore.ErrInvalidS3Config
	}
	for _, key := range []string{"ACCESS_KEY", "SECRET_KEY", "BUCKET", "REGION"} {
		value := get(key)
		if value == "" || strings.TrimSpace(value) != value || strings.ContainsAny(value, "\r\n") {
			return nil, motionstore.ErrInvalidS3Config
		}
	}
	transport := motionTransport(host, net.DefaultResolver.LookupNetIP, (&net.Dialer{Timeout: 5 * time.Second}).DialContext)
	store, err := motionstore.OpenS3(endpoint, get("BUCKET"), get("ACCESS_KEY"), get("SECRET_KEY"), get("REGION"), 8<<20, motionReadTransport{host, transport})
	if err != nil {
		return nil, err
	}
	media.MotionPhotoStore = store
	return transport.CloseIdleConnections, nil
}

type motionReadTransport struct {
	host      string
	transport http.RoundTripper
}

func (t motionReadTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method != http.MethodGet || req.URL.Scheme != "https" || req.URL.Host != t.host || req.Host != t.host {
		return nil, motionstore.ErrS3Request
	}
	return t.transport.RoundTrip(req)
}

// Only a trusted operator-supplied DNS origin, with no port, path or URL options.
var motionDNSName = regexp.MustCompile(`^([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}$`)

// Use a direct, IPv4-only transport. Leave TLS verification and SNI to net/http
// using the original hostname. OpenS3 calls RoundTrip, never following redirects.
func motionTransport(host string, lookup func(context.Context, string, string) ([]netip.Addr, error), dial func(context.Context, string, string) (net.Conn, error)) *http.Transport {
	return &http.Transport{
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: 10 * time.Second,
		IdleConnTimeout:       30 * time.Second,
		DisableCompression:    true,
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			if network != "tcp" || address != host+":443" {
				return nil, motionstore.ErrS3Request
			}
			ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			ips, err := lookup(ctx, "ip4", host+".")
			if err != nil || len(ips) == 0 {
				return nil, motionstore.ErrS3Request
			}
			// Validate the full answer, then dial a literal to avoid a second lookup.
			for _, ip := range ips {
				if !publicMotionIP(ip.Unmap()) {
					return nil, motionstore.ErrS3Request
				}
			}
			return dial(ctx, "tcp4", ips[0].Unmap().String()+":443")
		},
	}
}

func publicMotionIP(ip netip.Addr) bool {
	if !ip.Is4() || !ip.IsGlobalUnicast() || ip.IsPrivate() {
		return false
	}
	// Shared, documentation, transition, benchmarking, reserved and cloud platform addresses.
	for _, block := range []string{"0.0.0.0/8", "100.64.0.0/10", "168.63.129.16/32", "192.0.0.0/24", "192.0.2.0/24", "192.88.99.0/24", "198.18.0.0/15", "198.51.100.0/24", "203.0.113.0/24", "240.0.0.0/4"} {
		if netip.MustParsePrefix(block).Contains(ip) {
			return false
		}
	}
	return true
}

// The operator must control the root, its ancestors and mounts. Pin it once at
// startup for both motion/<camera>/<name> and legacy <camera>/<name> reads.
func openMotionRoot(root string) (*motionstore.Local, error) {
	invalid := errors.New("invalid " + motionRootEnv + ": expected an existing absolute non-root directory without symlinks")
	if !filepath.IsAbs(root) || filepath.Dir(root) == root || filepath.Clean(root) != root || strings.ContainsAny(root, "\x00\r\n") {
		return nil, invalid
	}
	if resolved, err := filepath.EvalSymlinks(root); err != nil || resolved != root {
		return nil, invalid
	}
	local, err := motionstore.Open(root, 8<<20)
	if err != nil {
		return nil, errors.New("cannot open " + motionRootEnv + " (requires a readable directory on Linux)")
	}
	return local, nil
}
