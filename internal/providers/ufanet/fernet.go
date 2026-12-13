package ufanet

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"strings"
)

const (
	fernetVersion  = 0x80
	ivOffset       = 1 + 8 // version and uint64 timestamp
	cipherOffset   = ivOffset + aes.BlockSize
	fernetOverhead = cipherOffset + sha256.Size
)

var fernetEncoding = base64.URLEncoding.Strict()

func (c *Codec) seal(payload []byte, timestamp uint64, iv [aes.BlockSize]byte) string {
	pad := aes.BlockSize - len(payload)%aes.BlockSize
	signed := make([]byte, cipherOffset+len(payload)+pad, fernetOverhead+len(payload)+pad)
	signed[0] = fernetVersion
	binary.BigEndian.PutUint64(signed[1:ivOffset], timestamp)
	copy(signed[ivOffset:cipherOffset], iv[:])
	body := signed[cipherOffset:]
	copy(body, payload)
	for i := len(payload); i < len(body); i++ {
		body[i] = byte(pad)
	}
	block, _ := aes.NewCipher(c.key[16:]) // fixed-length AES-128 key
	cipher.NewCBCEncrypter(block, iv[:]).CryptBlocks(body, body)
	mac := hmac.New(sha256.New, c.key[:16])
	mac.Write(signed)
	return fernetEncoding.EncodeToString(mac.Sum(signed))
}

func (c *Codec) open(token string, now, ttl uint64) ([]byte, bool) {
	// Go's strict decoder still skips CR/LF; the wire format does not.
	if len(token) > MaxTokenBytes || strings.ContainsAny(token, "\r\n") {
		return nil, false
	}
	raw, err := fernetEncoding.DecodeString(token)
	if err != nil || len(raw) < fernetOverhead+aes.BlockSize || raw[0] != fernetVersion || (len(raw)-fernetOverhead)%aes.BlockSize != 0 {
		return nil, false
	}
	signed, tag := raw[:len(raw)-sha256.Size], raw[len(raw)-sha256.Size:]
	mac := hmac.New(sha256.New, c.key[:16])
	mac.Write(signed)
	if !hmac.Equal(tag, mac.Sum(nil)) {
		return nil, false
	}

	// The timestamp and ciphertext are trusted only after MAC verification.
	// Subtract from the larger time rather than adding to a uint64 timestamp.
	issued := binary.BigEndian.Uint64(signed[1:ivOffset])
	if issued <= now && now-issued > ttl || issued > now && issued-now > maxClockSkew {
		return nil, false
	}
	body := signed[cipherOffset:]
	block, _ := aes.NewCipher(c.key[16:])
	cipher.NewCBCDecrypter(block, signed[ivOffset:cipherOffset]).CryptBlocks(body, body)
	pad := int(body[len(body)-1])
	if pad < 1 || pad > aes.BlockSize {
		return nil, false
	}
	for _, v := range body[len(body)-pad:] {
		if int(v) != pad {
			return nil, false
		}
	}
	return body[:len(body)-pad], true
}
