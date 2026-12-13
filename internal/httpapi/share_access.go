package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

var (
	ErrShareTokenInvalid  = errors.New("invalid share token")
	ErrShareTokenExpired  = errors.New("share token expired")
	ErrShareScopeMismatch = errors.New("share token does not match resource")
)

// ShareToken contains signed share claims, not an authenticated user session.
// A decoded token still needs a current sharings row to grant access.
type ShareToken struct {
	ID, UserID int64
	store.ShareScope
	IssuedAt, ExpiresAt int64
}

// ShareAccessRepository checks that a verified share's scope is still active.
type ShareAccessRepository interface {
	CheckShareAccess(context.Context, int64, store.ShareScope) error
}

// Keep numbers exact without accepting trailing JSON, and keep claim names
// case-sensitive as in PyJWT.
type shareJWTClaims struct{ jwt.MapClaims }

func (c *shareJWTClaims) UnmarshalJSON(data []byte) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	return d.Decode(&c.MapClaims)
}

// DecodeShareToken verifies a raw JWT, or (for query credentials only) one
// dash-encoded after every ten characters. A literal JWT always takes priority.
func (cfg AuthConfig) DecodeShareToken(raw string, query bool, now time.Time) (ShareToken, error) {
	if len(raw) > 8192 || strings.TrimSpace(cfg.ShareSecret) == "" {
		return ShareToken{}, ErrShareTokenInvalid
	}
	algorithm := cfg.algorithm()
	switch algorithm {
	case "HS256", "HS384", "HS512":
	default:
		return ShareToken{}, ErrShareTokenInvalid
	}
	// Validate numeric dates as exact Unix seconds below, rather than via the
	// library's floating-point MapClaims date conversion.
	parser := jwt.NewParser(jwt.WithValidMethods([]string{algorithm}), jwt.WithoutClaimsValidation())
	decode := func(raw string) (ShareToken, error) {
		var claims shareJWTClaims
		_, err := parser.ParseWithClaims(raw, &claims, func(token *jwt.Token) (any, error) {
			if _, ok := token.Method.(*jwt.SigningMethodHMAC); !ok {
				return nil, ErrShareTokenInvalid
			}
			return []byte(cfg.ShareSecret), nil
		})
		if err != nil {
			return ShareToken{}, ErrShareTokenInvalid
		}
		return shareTokenFromClaims(claims.MapClaims, now.Unix())
	}
	decoded, err := decode(raw)
	if err == nil || !query {
		return decoded, err
	}
	if candidate := undashShareQueryToken(raw); candidate != raw {
		if decoded, candidateErr := decode(candidate); candidateErr == nil || errors.Is(candidateErr, ErrShareTokenExpired) {
			return decoded, candidateErr
		}
	}
	return ShareToken{}, err
}

func shareTokenFromClaims(claims jwt.MapClaims, now int64) (ShareToken, error) {
	intClaim := func(key string) (int64, error) {
		n, _ := claims[key].(json.Number)
		return n.Int64()
	}
	iat, iatErr := intClaim("iat")
	exp, expErr := intClaim("exp")
	if iatErr != nil || expErr != nil || iat > now {
		return ShareToken{}, ErrShareTokenInvalid
	}
	if _, present := claims["nbf"]; present {
		if nbf, err := intClaim("nbf"); err != nil || nbf > now {
			return ShareToken{}, ErrShareTokenInvalid
		}
	}
	if exp <= now {
		return ShareToken{}, ErrShareTokenExpired
	}
	id, idErr := intClaim("sha_id")
	uid, uidErr := intClaim("user_id")
	deviceID, deviceErr := intClaim("device_id")
	if idErr != nil || uidErr != nil || deviceErr != nil {
		return ShareToken{}, ErrShareTokenInvalid
	}
	out := ShareToken{ID: id, UserID: uid, IssuedAt: iat, ExpiresAt: exp,
		ShareScope: store.ShareScope{DeviceID: deviceID}}
	out.Type, _ = claims["type"].(string)
	out.DeviceType, _ = claims["device_type"].(string)
	if v := claims["filename"]; v != nil {
		name, ok := v.(string)
		if !ok || out.Type != "record" {
			return ShareToken{}, ErrShareTokenInvalid
		}
		out.Filename = name
	}
	if out.ID <= 0 || out.UserID <= 0 || !out.ShareScope.Valid() {
		return ShareToken{}, ErrShareTokenInvalid
	}
	// PyJWT also checks optional audience and registered string claims.
	switch aud := claims["aud"].(type) {
	case nil:
	case string:
		if aud != "" {
			return ShareToken{}, ErrShareTokenInvalid
		}
	case []any:
		if len(aud) != 0 {
			return ShareToken{}, ErrShareTokenInvalid
		}
	default:
		return ShareToken{}, ErrShareTokenInvalid
	}
	for _, key := range []string{"sub", "jti"} {
		if v, present := claims[key]; present {
			if _, ok := v.(string); !ok {
				return ShareToken{}, ErrShareTokenInvalid
			}
		}
	}
	return out, nil
}

func undashShareQueryToken(raw string) string {
	var out strings.Builder
	out.Grow(len(raw))
	for len(raw) > 10 {
		out.WriteString(raw[:10])
		raw = raw[10:]
		if raw[0] == '-' {
			raw = raw[1:]
		}
	}
	out.WriteString(raw)
	return out.String()
}

// AuthorizeShareAccess requires the token's exact scope and a current DB row.
func (cfg AuthConfig) AuthorizeShareAccess(ctx context.Context, repo ShareAccessRepository, raw string, query bool, scope store.ShareScope, now time.Time) (ShareToken, error) {
	return cfg.authorizeShare(ctx, repo, raw, query, now, func(token ShareToken) bool { return token.ShareScope == scope })
}

// AuthorizeShareICE mirrors Python's ICE resolver: a header JWT for any live
// camera-stream share is sufficient. The DB check still binds the camera ID.
func (cfg AuthConfig) AuthorizeShareICE(ctx context.Context, repo ShareAccessRepository, raw string, now time.Time) (ShareToken, error) {
	return cfg.authorizeShare(ctx, repo, raw, false, now, func(token ShareToken) bool {
		return token.Type == "stream" && token.DeviceType == "cams"
	})
}

func (cfg AuthConfig) authorizeShare(ctx context.Context, repo ShareAccessRepository, raw string, query bool, now time.Time, matches func(ShareToken) bool) (ShareToken, error) {
	token, err := cfg.DecodeShareToken(raw, query, now)
	if err != nil {
		return ShareToken{}, err
	}
	if !matches(token) {
		return ShareToken{}, ErrShareScopeMismatch
	}
	if repo == nil {
		return ShareToken{}, store.ErrNoDB
	}
	if err := repo.CheckShareAccess(ctx, token.ID, token.ShareScope); err != nil {
		return ShareToken{}, err
	}
	return token, nil
}
