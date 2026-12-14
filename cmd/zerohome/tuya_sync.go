package main

import (
	"crypto/tls"
	"encoding/hex"
	"errors"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/httpapi"
	"github.com/zerolink-m/zerohome-go/internal/providers/tuya"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const tuyaSyncEnv = "ZEROHOME_TUYA_CLOUD_SYNC"

func tuyaSyncRequested(env []string, dsn string, incompatible bool) (bool, error) {
	var enabled bool
	var key string
	for _, entry := range env {
		name, value, _ := strings.Cut(entry, "=")
		switch {
		case name == tuyaSyncEnv:
			switch value {
			case "", "0":
			case "standalone-v1":
				enabled = true
			default:
				return false, errors.New("invalid " + tuyaSyncEnv + ": expected standalone-v1 or 0")
			}
		case name == "ZEROHOME_CONNECTION_KEY_HEX":
			key = value
		case strings.HasPrefix(name, "ZEROHOME_STAGING_"), strings.HasPrefix(name, "ZEROHOME_MEDIA_"), strings.HasPrefix(name, "ZEROHOME_CLUSTER"), strings.HasPrefix(name, "ZEROHOME_NODE_"), strings.HasPrefix(name, "ZEROHOME_TUYA_"):
			incompatible = true
		case strings.HasPrefix(name, "ZEROHOME_ALLOW_QUIESCENT_") && value == "1":
			incompatible = true
		}
	}
	if !enabled {
		return false, nil
	}
	if incompatible {
		return false, errors.New("Tuya sync requires ordinary standalone mode without quiescent deletion or Tuya overrides")
	}
	if dsn == "" {
		return false, errors.New("Tuya sync requires ZEROHOME_MYSQL_DSN")
	}
	if err := validateTuyaKey(key); err != nil {
		return false, err
	}
	return true, nil
}

func validateTuyaKey(key string) error {
	var decoded [32]byte
	defer clear(decoded[:])
	if len(key) != 64 {
		return store.ErrConnectionKeyUnavailable
	}
	if _, err := hex.Decode(decoded[:], []byte(key)); err != nil {
		return store.ErrConnectionKeyUnavailable
	}
	return nil
}

// A plain Store deliberately lacks SyncConnection. No startup or periodic sync.
func ordinaryRepository(repo store.Store, cloud tuyaTransport) httpapi.SessionRepository {
	if cloud == nil {
		return repo
	}
	return store.ConnectionSync{Store: repo, Transport: cloud}
}

// Separate pools pin DNS checks, TLS identity and request authority to the same
// host. The provider uses RoundTrip directly and rejects every 3xx response.
type tuyaTransport map[string]http.RoundTripper

func newTuyaTransport() tuyaTransport {
	pools := make(tuyaTransport)
	for _, host := range tuya.CloudHosts() {
		tr := motionTransport(host, net.DefaultResolver.LookupNetIP, (&net.Dialer{Timeout: 5 * time.Second}).DialContext)
		tr.TLSClientConfig = &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12}
		tr.MaxResponseHeaderBytes = 64 << 10
		pools[host] = tr
	}
	return pools
}

func (p tuyaTransport) closeIdleConnections() {
	for _, tr := range p {
		if pool, ok := tr.(interface{ CloseIdleConnections() }); ok {
			pool.CloseIdleConnections()
		}
	}
}

func (p tuyaTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	u := req.URL
	tr := p[u.Host]
	if tr == nil || u.Scheme != "https" || req.Host != u.Host || u.User != nil ||
		u.Opaque != "" || u.Fragment != "" || req.Method != http.MethodGet {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, tuya.ErrInvalidRequest
	}
	resp, err := tr.RoundTrip(req)
	if err != nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		return nil, tuya.ErrTransport
	}
	return resp, nil
}
