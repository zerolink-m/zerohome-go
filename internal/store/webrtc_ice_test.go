package store

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestWebRTCICEConfig(t *testing.T) {
	const secret = "synthetic-turn-secret"
	now := time.Unix(1000, 0)
	for _, tc := range []struct {
		name   string
		cfg    WebRTCICEConfig
		expiry int64
		want   string
	}{
		{name: "unset", want: `{"ice_servers":[],"ttl":3600}`},
		{name: "STUN without TURN secret", cfg: WebRTCICEConfig{STUNServer: "stun:stun.example.invalid:3478", TURNServer: "turn:turn.example.invalid"}, want: `{"ice_servers":[{"urls":["stun:stun.example.invalid:3478"]}],"ttl":3600}`},
		{name: "secret without TURN URL", cfg: WebRTCICEConfig{TURNSecret: secret, CredentialTTLSeconds: -1}, want: `{"ice_servers":[],"ttl":1}`},
		{name: "pinned ordering and HMAC", cfg: WebRTCICEConfig{STUNServer: "stun:stun.example.invalid", TURNServer: "turn:turn.example.invalid", TURNSServer: "turns:[2001:db8::1]:5349", TURNSecret: secret, CredentialTTLSeconds: 60}, want: `{"ice_servers":[{"urls":["stun:stun.example.invalid"]},{"urls":["turn:turn.example.invalid?transport=udp","turns:[2001:db8::1]:5349?transport=tcp"],"username":"1060","credential":"gLllcFBsld7iaLdTpaoszPl1Qhc="}],"ttl":60}`},
		{name: "preserve explicit transport and shorten to share expiry", cfg: WebRTCICEConfig{TURNServer: "turn:turn.example.invalid?transport=tcp", TURNSecret: secret}, expiry: 1060, want: `{"ice_servers":[{"urls":["turn:turn.example.invalid?transport=tcp"],"username":"1060","credential":"gLllcFBsld7iaLdTpaoszPl1Qhc="}],"ttl":60}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ice, err := tc.cfg.ClientICE(now, tc.expiry)
			if err != nil {
				t.Fatal(err)
			}
			got, err := json.Marshal(ice)
			if err != nil || string(got) != tc.want {
				t.Fatalf("ICE response = %s (%v); want %s", got, err, tc.want)
			}
			cfg, err := json.Marshal(tc.cfg)
			if err != nil || strings.Contains(string(cfg), secret) {
				t.Fatal("config serialized the TURN secret")
			}
		})
	}
}

func TestWebRTCICEConfigFailsClosed(t *testing.T) {
	const secret = "synthetic-turn-secret"
	now := time.Unix(1000, 0)
	for _, tc := range []struct {
		name   string
		cfg    WebRTCICEConfig
		expiry int64
		want   error
	}{
		{"userinfo", WebRTCICEConfig{TURNServer: "turn:name:" + secret + "@turn.example.invalid", TURNSecret: secret}, 0, ErrWebRTCICEConfig},
		{"arbitrary query", WebRTCICEConfig{TURNSServer: "turns:turn.example.invalid?credential=" + secret, TURNSecret: secret}, 0, ErrWebRTCICEConfig},
		{"STUN cannot contain credentials either", WebRTCICEConfig{STUNServer: "stun:name:" + secret + "@stun.example.invalid"}, 0, ErrWebRTCICEConfig},
		{"scheme mismatch", WebRTCICEConfig{TURNSServer: "stun:turn.example.invalid", TURNSecret: secret}, 0, ErrWebRTCICEConfig},
		{"overlong TURN TTL", WebRTCICEConfig{TURNServer: "turn:turn.example.invalid", TURNSecret: secret, CredentialTTLSeconds: 3601}, 0, ErrWebRTCICEConfig},
		{"expired share", WebRTCICEConfig{TURNServer: "turn:turn.example.invalid", TURNSecret: secret}, 1000, ErrTokenExpired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.cfg.ClientICE(now, tc.expiry)
			if !errors.Is(err, tc.want) || strings.Contains(err.Error(), secret) || got.Servers != nil || got.TTL != 0 {
				t.Fatalf("unsafe config response = %#v (%v)", got, err)
			}
		})
	}
}
