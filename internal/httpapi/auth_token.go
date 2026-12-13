package httpapi

import (
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func (cfg AuthConfig) algorithm() string {
	if cfg.LegacyAlgorithm == "" {
		return "HS256"
	}
	return cfg.LegacyAlgorithm
}

func (s *server) verifyLegacy(raw string, now time.Time) (int64, int64, error) {
	invalid := func() (int64, int64, error) { return 0, 0, s.sessionError("167", "Токен невалиден", nil) }
	if len(raw) > 8192 {
		return 0, 0, s.sessionError("139", "Неверный формат токена", nil)
	}
	algorithm := s.authConfig.algorithm()
	if algorithm != "HS256" && algorithm != "HS384" && algorithm != "HS512" {
		return invalid()
	}
	parser := jwt.NewParser(jwt.WithValidMethods([]string{algorithm}), jwt.WithJSONNumber(), jwt.WithTimeFunc(func() time.Time { return now }), jwt.WithIssuedAt())
	errAlgorithm := errors.New("legacy JWT algorithm rejected")
	unverified, _, err := parser.ParseUnverified(raw, jwt.MapClaims{})
	if errors.Is(err, jwt.ErrTokenUnverifiable) {
		return 0, 0, s.sessionError("174", "Недопустимый алгоритм токена", nil)
	}
	if err != nil {
		return 0, 0, s.sessionError("139", "Неверный формат токена", nil)
	}
	if unverified.Method.Alg() != algorithm {
		return 0, 0, s.sessionError("174", "Недопустимый алгоритм токена", nil)
	}
	if s.authConfig.LegacySessionSecret == "" {
		return invalid()
	}
	claims := jwt.MapClaims{}
	_, err = parser.ParseWithClaims(raw, claims, func(t *jwt.Token) (any, error) {
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok || t.Method.Alg() != algorithm {
			return nil, errAlgorithm
		}
		return []byte(s.authConfig.LegacySessionSecret), nil
	})
	switch {
	case errors.Is(err, errAlgorithm):
		return 0, 0, s.sessionError("174", "Недопустимый алгоритм токена", nil)
	case errors.Is(err, jwt.ErrTokenMalformed):
		return 0, 0, s.sessionError("139", "Неверный формат токена", nil)
	case errors.Is(err, jwt.ErrTokenSignatureInvalid):
		return 0, 0, s.sessionError("172", "Токен подписан неверным ключом", nil)
	case errors.Is(err, jwt.ErrTokenExpired):
		return 0, 0, s.sessionError("170", "Токен истёк", nil)
	case err != nil:
		return invalid()
	}
	// Legacy session JWTs are not issued for an audience. Don't accept a
	// credential scoped to another service even when it uses the same key.
	if aud, ok := claims["aud"]; ok && aud != nil {
		empty := false
		switch value := aud.(type) {
		case string:
			empty = value == ""
		case []any:
			empty = len(value) == 0
		}
		if !empty {
			return invalid()
		}
	}
	for _, key := range []string{"sub", "jti"} {
		if value, ok := claims[key]; ok {
			if _, ok := value.(string); !ok {
				return invalid()
			}
		}
	}
	uid, okUID := legacyClaimInt(claims["uid"])
	sid, okSID := legacyClaimInt(claims["sid"])
	_, okIAT := legacyClaimInt(claims["iat"])
	_, okEXP := legacyClaimInt(claims["exp"])
	if !okUID || !okSID || !okIAT || !okEXP || uid < 1 || sid < 1 {
		return invalid()
	}
	return uid, sid, nil
}

func legacyClaimInt(value any) (int64, bool) {
	var raw string
	switch v := value.(type) {
	case json.Number:
		raw = v.String()
	case string:
		raw = v
	default:
		return 0, false
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	return n, err == nil
}
