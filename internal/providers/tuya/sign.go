// Package tuya prepares Tuya Cloud signatures offline. It has no transport or
// token lifecycle. The compatibility reference is Python revision
// 2d9667fa5862e34a8cf7240a017bc40a61cc5a61, app/services/tuya/{client,utils}.py.
package tuya

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/url"
	"strings"
	"unicode/utf8"
)

const (
	maxPathBytes    = 4096
	maxFieldBytes   = 4096
	maxSignedHeader = 32
)

// Header is an additional signed header. Order, name spelling, and value
// whitespace are significant. Names must be unique case-insensitively and
// must not collide with generated headers. The Python signature helper accepts
// these headers, but its request builder always emits an empty list.
type Header struct{ Name, Value string }

// Request contains all inputs to offline signing. Path is an already escaped
// path without a query or fragment. TimestampMS and Nonce are caller-supplied;
// an empty Nonce is signed as-is. TokenEndpoint omits AccessToken from both the
// signature and headers, even if set. Otherwise an empty token is also omitted
// (matching the signature helper; the Python transport acquires one first).
type Request struct {
	Method, Path                 string
	AccessID, AccessSecret       string
	AccessToken                  string
	TimestampMS, Nonce, Language string // Empty Language defaults to "en".
	TokenEndpoint                bool
	Query                        map[string]any
	Body                         any // See SerializeBody for supported values.
	SignedHeaders                []Header
}

// SignedRequest contains the bytes and metadata to which the signature applies.
// Target is the escaped path and form-encoded wire query; CanonicalTarget is
// the path and raw, unescaped query used only for signing. Treat the result as
// sensitive and do not log it.
type SignedRequest struct {
	Method, Target, CanonicalTarget string
	Body                            []byte
	Headers                         map[string]string
}

// SignRequest prepares a request without performing I/O. It takes ownership of
// no inputs; the returned body and headers are independent of them.
func SignRequest(in Request) (SignedRequest, error) {
	if len(in.Method) > 32 || !token(in.Method) || !validPath(in.Path) {
		return SignedRequest{}, errors.New("tuya: invalid method or path")
	}
	if in.TokenEndpoint {
		in.AccessToken = ""
	}
	if in.Language == "" {
		in.Language = "en"
	}
	if in.AccessID == "" || in.AccessSecret == "" || len(in.AccessSecret) > maxFieldBytes ||
		!utf8.ValidString(in.AccessSecret) || !decimal(in.TimestampMS) ||
		!headerValue(in.AccessID) || !headerValue(in.AccessToken) ||
		!headerValue(in.Nonce) || !headerValue(in.Language) {
		return SignedRequest{}, errors.New("tuya: invalid signing metadata")
	}
	if len(in.SignedHeaders) > maxSignedHeader {
		return SignedRequest{}, errors.New("tuya: too many signed headers")
	}
	headers := map[string]string{
		"client_id": in.AccessID, "sign_method": "HMAC-SHA256", "t": in.TimestampMS,
		"nonce": in.Nonce, "lang": in.Language, "Content-Type": "application/json;charset=utf-8",
		"Signature-Headers": "",
	}
	if in.AccessToken != "" {
		headers["access_token"] = in.AccessToken
	}
	seen := map[string]bool{
		"client_id": true, "sign": true, "sign_method": true, "t": true,
		"nonce": true, "lang": true, "content-type": true, "signature-headers": true,
		"access_token": true,
	}
	var block strings.Builder
	names := make([]string, 0, len(in.SignedHeaders))
	for _, h := range in.SignedHeaders {
		if len(h.Name) > 128 || !token(h.Name) || !headerValue(h.Value) {
			return SignedRequest{}, errors.New("tuya: invalid signed header")
		}
		name := strings.ToLower(h.Name)
		if seen[name] {
			return SignedRequest{}, errors.New("tuya: duplicate or reserved signed header")
		}
		seen[name] = true
		names = append(names, h.Name)
		headers[h.Name] = h.Value
		block.WriteString(h.Name)
		block.WriteByte(':')
		block.WriteString(h.Value)
		block.WriteByte('\n')
	}
	headers["Signature-Headers"] = strings.Join(names, ":")

	raw, wire, err := CanonicalizeQuery(in.Query)
	if err != nil {
		return SignedRequest{}, err
	}
	body, err := SerializeBody(in.Body)
	if err != nil {
		return SignedRequest{}, err
	}
	method := strings.ToUpper(in.Method)
	target, canonicalTarget := in.Path, in.Path
	if raw != "" {
		canonicalTarget += "?" + raw
		target += "?" + wire
	}
	digest := sha256.Sum256(body)
	stringToSign := method + "\n" + hex.EncodeToString(digest[:]) + "\n" + block.String() + "\n" + canonicalTarget
	mac := hmac.New(sha256.New, []byte(in.AccessSecret))
	for _, s := range []string{in.AccessID, in.AccessToken, in.TimestampMS, in.Nonce, stringToSign} {
		mac.Write([]byte(s))
	}
	headers["sign"] = strings.ToUpper(hex.EncodeToString(mac.Sum(nil)))
	return SignedRequest{Method: method, Target: target, CanonicalTarget: canonicalTarget, Body: body, Headers: headers}, nil
}

func validPath(s string) bool {
	if len(s) == 0 || len(s) > maxPathBytes || s[0] != '/' || strings.HasPrefix(s, "//") {
		return false
	}
	decoded, err := url.PathUnescape(s)
	return err == nil && (&url.URL{Path: decoded, RawPath: s}).EscapedPath() == s
}

func token(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.ContainsRune("!#$%&'*+-.^_`|~", rune(c))) {
			return false
		}
	}
	return true
}

func headerValue(s string) bool {
	if len(s) > maxFieldBytes {
		return false
	}
	for i := 0; i < len(s); i++ {
		if c := s[i]; c != '\t' && (c < ' ' || c > '~') {
			return false
		}
	}
	return true
}

func decimal(s string) bool {
	if len(s) == 0 || len(s) > 20 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
