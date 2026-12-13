package ufanet

import (
	"crypto/aes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
	"strings"
	"testing"
	"time"
)

const (
	vectorSecret = "synthetic-ufanet-secret-雪"
	vectorTime   = 1700000000
	vectorHost   = "cam.ufanet.ru"
	liveURL      = "https://CAM.ufanet.ru:443/live/segment.ts?token=synthetic&part=1"
	liveToken    = "gAAAAABlU_EAAAECAwQFBgcICQoLDA0OD3r1tc22kHnkpvECq6VfaKcS-z9mngLlR-g-sztCTbf97qvjvyBq8kjzBPM3WAJ1t5nyGaCNkvNSJNdHji1j7oX3HGWmCdZEBSczvMmp92dUihePtDzqYSWmlC0K9H56C6UPaJwgCxUj5ZgUJt8_fUlFbvAHHhI1B_8FbX8PKkdg"
	archiveScope = "archive:1700000000:7200"
	archiveURL   = "https://cam.ufanet.ru/archive/segment.ts?token=synthetic"
	archiveToken = "gAAAAABlU_EAEBESExQVFhcYGRobHB0eH7HZwU8Uwh5pqfSoG-T4BCOWTo_vuVRQjTMVneAVIa-KdpaaA_vzH1n6IJ53H5npGGp0bx5UOs5JBskHk2g2QrxAtagIHMcQRk6Fy3midRLjDt9tAaIX_ESJ2IkIQo8JR47_psse81cXbV0rTepouoz-GK9E1Yp1ETS-e0UMQnJFzYqfTXcpwmhP_tfPRmWr4w=="
	unicodeToken = "gAAAAABlU_EAICEiIyQlJicoKSorLC0uL1OCRTiu4YaIaLOm_hrSuiSsFgGo8FJjaJMX_30U7-68_fFY-YHMdc9oUED7oGwvY2zbu7uY1aqWaxuumiY8lNcXZXQkQP1ZZ347zgo3pNEmYTsZuj4Nl_PTxYVLfKvNdRNp2YwvZj43497HDlfVn8q7972AMDNnvXY6IfSNSAxm"
)

func testCodec(t *testing.T, secret string) *Codec {
	t.Helper()
	c, err := NewCodec(secret)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestPythonVectors(t *testing.T) {
	// Generated with only checked_url, _cipher, seal_resource and open_resource
	// from the pinned source, cryptography 50.0.2, a synthetic settings object,
	// time.time = 1700000000 and os.urandom returning the specified IVs.
	c := testCodec(t, vectorSecret)
	now := time.Unix(vectorTime, 0)
	for _, v := range []struct {
		name, scope, url, token string
		ivStart                 byte
	}{
		{"live", LiveScope, liveURL, liveToken, 0},
		{"archive", archiveScope, archiveURL, archiveToken, 16},
		{"unicode", LiveScope, "https://cam.ufanet.ru/live/雪𐐷.ts?token=synthetic", unicodeToken, 32},
	} {
		t.Run(v.name, func(t *testing.T) {
			mediaURL, host, err := c.OpenResource(v.token, 12, v.scope, now)
			if err != nil || mediaURL != v.url || host != vectorHost {
				t.Fatalf("opening Python vector: %q, %q, %v", mediaURL, host, err)
			}
			goToken, err := c.SealResource(12, v.url, vectorHost, v.scope, now)
			if err != nil {
				t.Fatal(err)
			}
			payload, ok := c.open(goToken, vectorTime, scopeTTL(v.scope))
			if !ok {
				t.Fatal("could not authenticate Go-generated token")
			}
			// With the Python IV the Go-generated plaintext must give the
			// exact Python envelope, including its compact JSON representation.
			var iv [aes.BlockSize]byte
			for i := range iv {
				iv[i] = v.ivStart + byte(i)
			}
			if c.seal(payload, vectorTime, iv) != v.token {
				t.Fatal("Go descriptor does not match the pinned Python wire format")
			}
			otherToken, err := c.SealResource(12, v.url, vectorHost, v.scope, now)
			if err != nil || goToken == otherToken {
				t.Fatal("sealing twice must use distinct random IVs")
			}
		})
	}
}

func TestScopeAndTTL(t *testing.T) {
	c := testCodec(t, vectorSecret)
	if scope, err := ArchiveScope(vectorTime, 7200); err != nil || scope != archiveScope {
		t.Fatalf("ArchiveScope: %q, %v", scope, err)
	}
	if _, err := ArchiveScope(1, 86401); !errors.Is(err, ErrInvalidResource) {
		t.Fatal("accepted an archive duration over the pinned maximum")
	}
	for _, tc := range []struct {
		name, token, scope string
		id, elapsed        int64
		valid              bool
	}{
		{"live at expiry", liveToken, LiveScope, 12, 3600, true},
		{"live expired", liveToken, LiveScope, 12, 3601, false},
		{"archive after live TTL", archiveToken, archiveScope, 12, 7200, true},
		{"archive at expiry", archiveToken, archiveScope, 12, 10800, true},
		{"archive expired", archiveToken, archiveScope, 12, 10801, false},
		{"at future tolerance", liveToken, LiveScope, 12, -60, true},
		{"too far in future", liveToken, LiveScope, 12, -61, false},
		{"wrong camera", liveToken, LiveScope, 13, 0, false},
		{"live as archive", liveToken, archiveScope, 12, 0, false},
		{"archive as live", archiveToken, LiveScope, 12, 0, false},
		{"wrong start", archiveToken, "archive:1700000001:7200", 12, 0, false},
		{"different TTL", archiveToken, "archive:1700000000:7201", 12, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			u, h, err := c.OpenResource(tc.token, tc.id, tc.scope, time.Unix(vectorTime+tc.elapsed, 0))
			if tc.valid && err != nil || !tc.valid && (!errors.Is(err, ErrInvalidResource) || u != "" || h != "") {
				t.Fatalf("valid=%v, got %q, %q, %v", tc.valid, u, h, err)
			}
		})
	}
	for _, scope := range []string{"", "LIVE", "archive:1:0", "archive:0:1", "archive:01:2", "archive:1:+2", "archive:1:86401", "archive:1:2:3"} {
		if _, err := c.SealResource(12, liveURL, vectorHost, scope, time.Unix(vectorTime, 0)); !errors.Is(err, ErrInvalidResource) {
			t.Fatalf("accepted unsupported scope %q", scope)
		}
	}
}

func TestRejectInvalidEnvelopes(t *testing.T) {
	c := testCodec(t, vectorSecret)
	now := time.Unix(vectorTime, 0)
	changeByte := func(offset int) string {
		b, _ := fernetEncoding.DecodeString(liveToken)
		b[offset] ^= 1
		return fernetEncoding.EncodeToString(b)
	}
	badPadding, _ := fernetEncoding.DecodeString(c.seal([]byte{1}, vectorTime, [16]byte{}))
	badPadding[cipherOffset-1] ^= 15 // Changes last decrypted byte from 15 to 0.
	mac := hmac.New(sha256.New, c.key[:16])
	mac.Write(badPadding[:len(badPadding)-sha256.Size])
	copy(badPadding[len(badPadding)-sha256.Size:], mac.Sum(nil))
	for _, token := range []string{
		"", "not-a-token", liveToken[:len(liveToken)-4], strings.TrimRight(archiveToken, "="),
		"\n" + liveToken, liveToken + "=", strings.Repeat("A", MaxTokenBytes+1),
		changeByte(0), changeByte(1), changeByte(ivOffset), changeByte(cipherOffset),
		changeByte(len(liveToken)*3/4 - 1), fernetEncoding.EncodeToString(badPadding),
		c.seal([]byte(`[12,"`+liveURL+`","cam.ufanet.ru","live"]`), math.MaxUint64, [16]byte{}),
	} {
		if u, h, err := c.OpenResource(token, 12, LiveScope, now); err != ErrInvalidResource || u != "" || h != "" {
			t.Fatal("accepted invalid envelope or returned its contents")
		}
	}
	for _, inactive := range []*Codec{nil, {}, testCodec(t, "synthetic-other-key")} {
		if _, _, err := inactive.OpenResource(liveToken, 12, LiveScope, now); err != ErrInvalidResource {
			t.Fatal("accepted an uninitialized or incorrect key")
		}
	}
	if _, err := NewCodec(""); err == nil {
		t.Fatal("accepted missing secret")
	}
}

func TestRejectInvalidAuthenticatedPayloads(t *testing.T) {
	c := testCodec(t, vectorSecret)
	now := time.Unix(vectorTime, 0)
	for _, payload := range []string{
		`{"camera":12}`, `[]`, `[12,"` + liveURL + `","cam.ufanet.ru","live",0]`,
		`[12,"` + liveURL + `","cam.ufanet.ru","live"] null`,
		`[12.0,"` + liveURL + `","cam.ufanet.ru","live"]`,
		`["12","` + liveURL + `","cam.ufanet.ru","live"]`,
		`[12,null,"cam.ufanet.ru","live"]`,
		`[12,"https://cam.ufanet.ru/\ud800","cam.ufanet.ru","live"]`,
		"[12,\"https://cam.ufanet.ru/\xff\",\"cam.ufanet.ru\",\"live\"]",
	} {
		token := c.seal([]byte(payload), vectorTime, [16]byte{})
		if u, h, err := c.OpenResource(token, 12, LiveScope, now); err != ErrInvalidResource || u != "" || h != "" {
			t.Fatalf("accepted malformed authenticated payload %q", payload)
		}
	}
}

func TestResourceURLValidation(t *testing.T) {
	c := testCodec(t, vectorSecret)
	now := time.Unix(vectorTime, 0)
	for _, tc := range []struct{ url, host string }{
		{"http://cam.ufanet.ru/path", vectorHost},
		{"https://cam.ufanet.ru:8443/path", vectorHost},
		{"https://cam.ufanet.ru:/path", vectorHost},
		{"https://cam.ufanet.ru/path#", vectorHost},
		{"https://cam.ufanet.ru/path#fragment", vectorHost},
		{"https://@cam.ufanet.ru/path", vectorHost},
		{"https://user:pass@cam.ufanet.ru/path", vectorHost},
		{"https://cam.ufanet.ru.evil.invalid/path", vectorHost},
		{"https://[cam.ufanet.ru]/path", vectorHost},
		{"https://K.ufanet.ru/path", "k.ufanet.ru"},
		{"https://other.ufanet.ru/path", vectorHost},
		{"https://cam.ufanet.ru/path?broken=%xx", vectorHost},
		{"https://cam.ufanet.ru/path\r\n", vectorHost},
		{"https://ufanet.ru/path", "ufanet.ru"},
		{"https://.ufanet.ru/path", ".ufanet.ru"},
		{"https://cam.ufanet.ru/path", "CAM.ufanet.ru"},
	} {
		if _, err := c.SealResource(12, tc.url, tc.host, LiveScope, now); err != ErrInvalidResource {
			t.Errorf("sealed invalid URL %q for %q", tc.url, tc.host)
		}
		payload := appendJSONString([]byte("[12,"), tc.url)
		payload = appendJSONString(append(payload, ','), tc.host)
		payload = append(payload, `,"live"]`...)
		if _, _, err := c.OpenResource(c.seal(payload, vectorTime, [16]byte{}), 12, LiveScope, now); err != ErrInvalidResource {
			t.Errorf("opened invalid URL %q for %q", tc.url, tc.host)
		}
	}
}

func TestByteLimitsAndTimestamp(t *testing.T) {
	c := testCodec(t, vectorSecret)
	now := time.Unix(vectorTime, 900000000)
	fixedBytes := len(`[12,"https://cam.ufanet.ru/","cam.ufanet.ru","live"]`)
	remaining := maxPayloadBytes - fixedBytes
	for _, suffix := range []string{
		strings.Repeat("x", remaining),
		strings.Repeat("雪", remaining/6) + strings.Repeat("x", remaining%6),
	} {
		mediaURL := "https://cam.ufanet.ru/" + suffix
		token, err := c.SealResource(12, mediaURL, vectorHost, LiveScope, now)
		if err != nil || len(token) > MaxTokenBytes {
			t.Fatalf("max payload: token length %d, err %v", len(token), err)
		}
		b, _ := fernetEncoding.DecodeString(token)
		if binary.BigEndian.Uint64(b[1:ivOffset]) != vectorTime {
			t.Fatal("did not encode issuance in whole Unix seconds")
		}
		if got, _, err := c.OpenResource(token, 12, LiveScope, now); err != nil || got != mediaURL {
			t.Fatal("could not open a descriptor at the payload limit")
		}
		if _, err := c.SealResource(12, mediaURL+"x", vectorHost, LiveScope, now); err != ErrInvalidResource {
			t.Fatal("sealed a descriptor that would exceed the Python token limit")
		}
		payload, _ := c.open(token, vectorTime, scopeTTL(LiveScope))
		payload = append(payload, ' ') // Valid JSON, but pushes the envelope over the limit.
		oversized := c.seal(payload, vectorTime, [16]byte{})
		if len(oversized) <= MaxTokenBytes {
			t.Fatal("expected the test envelope to exceed the token limit")
		}
		if _, _, err := c.OpenResource(oversized, 12, LiveScope, now); err != ErrInvalidResource {
			t.Fatal("opened an authenticated descriptor over the token limit")
		}
	}
}
