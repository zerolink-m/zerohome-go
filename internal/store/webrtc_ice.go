package store

import (
	"crypto/hmac"
	"crypto/sha1" // coturn's TURN REST authentication requires HMAC-SHA1.
	"encoding/base64"
	"math"
	"strconv"
	"strings"
	"time"
)

const DefaultWebRTCICECredentialTTLSeconds = 3600

const ErrWebRTCICEConfig Error = "invalid WebRTC ICE configuration"

// WebRTCICEConfig holds server-side settings, not the public response.
type WebRTCICEConfig struct {
	STUNServer           string
	TURNServer           string
	TURNSServer          string
	TURNSecret           string `json:"-"`
	CredentialTTLSeconds int64  // Zero uses the pinned default.
}

type WebRTCICEServer struct {
	URLs       []string `json:"urls"`
	Username   string   `json:"username,omitempty"`
	Credential string   `json:"credential,omitempty"`
}

type WebRTCICE struct {
	Servers []WebRTCICEServer `json:"ice_servers"`
	TTL     int64             `json:"ttl"`
}

// ClientICE builds browser configuration entirely locally. Call only after
// authenticating the request. A nonzero shareExpiry bounds the lifetime of TURN
// credentials minted for a share. This does not contact any ICE server.
func (cfg WebRTCICEConfig) ClientICE(now time.Time, shareExpiry int64) (WebRTCICE, error) {
	ttl := cfg.CredentialTTLSeconds
	if ttl == 0 {
		ttl = DefaultWebRTCICECredentialTTLSeconds
	}
	ttl = max(1, ttl)
	ice := WebRTCICE{Servers: make([]WebRTCICEServer, 0, 2), TTL: ttl}
	if cfg.STUNServer != "" {
		stun, err := iceURL(settingSTUN, cfg.STUNServer, "")
		if err != nil {
			return WebRTCICE{}, err
		}
		ice.Servers = append(ice.Servers, WebRTCICEServer{URLs: []string{stun}})
	}
	if strings.TrimSpace(cfg.TURNSecret) == "" || (cfg.TURNServer == "" && cfg.TURNSServer == "") {
		return ice, nil
	}
	nowUnix := now.Unix()
	if ttl > DefaultWebRTCICECredentialTTLSeconds || nowUnix > math.MaxInt64-ttl {
		return WebRTCICE{}, ErrWebRTCICEConfig
	}
	expires := nowUnix + ttl
	if shareExpiry != 0 {
		if shareExpiry <= nowUnix {
			return WebRTCICE{}, ErrTokenExpired
		}
		expires = min(expires, shareExpiry)
		ice.TTL = expires - nowUnix
	}
	urls := make([]string, 0, 2)
	for _, v := range []struct {
		kind           settingKind
		raw, transport string
	}{
		{settingTURN, cfg.TURNServer, "udp"}, {settingTURNS, cfg.TURNSServer, "tcp"},
	} {
		if v.raw == "" {
			continue
		}
		u, err := iceURL(v.kind, v.raw, v.transport)
		if err != nil {
			return WebRTCICE{}, err
		}
		urls = append(urls, u)
	}
	username := strconv.FormatInt(expires, 10)
	mac := hmac.New(sha1.New, []byte(cfg.TURNSecret))
	_, _ = mac.Write([]byte(username))
	ice.Servers = append(ice.Servers, WebRTCICEServer{URLs: urls, Username: username, Credential: base64.StdEncoding.EncodeToString(mac.Sum(nil))})
	return ice, nil
}

// Accept STUN/TURN URI authority only, with an optional TURN transport hint.
// Never reflect URL userinfo or arbitrary query values as client configuration.
func iceURL(kind settingKind, raw, transport string) (string, error) {
	if strings.TrimSpace(raw) != raw || !safeSettingEndpoint(kind, raw) {
		return "", ErrWebRTCICEConfig
	}
	if transport != "" && !strings.ContainsRune(raw, '?') {
		raw += "?transport=" + transport
	}
	return raw, nil
}
