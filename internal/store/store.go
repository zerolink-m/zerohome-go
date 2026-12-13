// Package store implements session storage against the existing MySQL schema.
package store

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"regexp"
	"strings"
	"time"
)

// Store uses a caller-managed database connection pool.
type Store struct {
	DB *sql.DB
	// RecordingRoot bounds filesystem checks for issuing local recording shares.
	// Empty disables those checks rather than opening arbitrary camera paths.
	RecordingRoot string
}

// Error is an application-level sentinel. Database errors remain distinct and
// are wrapped with operation context.
type Error string

func (e Error) Error() string { return string(e) }

const (
	ErrTokenMissing      Error = "bearer token is missing"
	ErrTokenInvalid      Error = "bearer token is invalid or revoked"
	ErrTokenExpired      Error = "session has expired"
	ErrUserAgentMismatch Error = "session user agent does not match"
	ErrForbidden         Error = "access to another user's sessions is forbidden"
	ErrUserNotFound      Error = "user not found"
	ErrInvalidFilter     Error = "invalid session filter"
	ErrInvalidSearch     Error = "invalid session search"
	ErrInvalidSort       Error = "invalid session sort"
	ErrInvalidPage       Error = "invalid session pagination"
	ErrLimitTooLarge     Error = "session page limit exceeds the maximum"
	ErrNoDB              Error = "store has no database"
)

// SessionIdleTimeout is measured from the persisted last_seen Unix timestamp.
const SessionIdleTimeout = 30 * 24 * time.Hour

const activityIntervalSeconds int64 = 60

func idleCutoff(now time.Time) int64 {
	return now.Unix() - int64(SessionIdleTimeout/time.Second)
}

// Principal is the authenticated identity. Role is read from the current user
// row, not from the credential or a cache.
type Principal struct {
	UserID    int64
	SessionID int64
	Role      string
}

const bearerFrom = `
FROM sessions AS s JOIN users AS u ON u.id = s.uid
WHERE s.token_hash = ?`

const lookupBearer = `SELECT s.id, s.uid, u.role, s.last_seen, s.token_hash` + bearerFrom
const lookupRequestBearer = `SELECT s.id, s.uid, u.role, s.last_seen, s.token_hash, s.ua` + bearerFrom

// Compare the digest bytewise in conditional writes as MySQL's default
// collation may treat distinct strings as equal. The ordinary equality lookup
// above can still use the token-hash index; its result is verified bytewise.
const sameSession = ` WHERE id = ? AND CAST(token_hash AS BINARY) = CAST(? AS BINARY)`
const deleteExpiredBearer = `DELETE FROM sessions` + sameSession + ` AND last_seen <= ?`
const deleteMismatchedBearer = `DELETE FROM sessions` + sameSession
const updateBearerActivity = `UPDATE sessions SET last_seen = ?` + sameSession + ` AND last_seen > ? AND last_seen < ?`
const updateBearerUA = `UPDATE sessions SET ua = ?, last_seen = GREATEST(last_seen, ?), updated_at = GREATEST(updated_at, ?)` +
	sameSession + ` AND last_seen > ? AND CAST(ua AS BINARY) = CAST(? AS BINARY)`

// Python's Unicode \d matches decimal digits; Go's \d only matches ASCII.
var uaDigits = regexp.MustCompile(`\p{Nd}+`)

// Authenticate accepts an already extracted opaque bearer token, not an HTTP
// header. It does not enforce User-Agent binding or refresh live activity. Use
// AuthenticateRequest for HTTP requests that require User-Agent binding.
func (s Store) Authenticate(ctx context.Context, token string, now time.Time) (Principal, error) {
	return s.authenticate(ctx, token, nil, now, false)
}

// AuthenticateRequest authenticates an already extracted bearer token and binds
// it to the request User-Agent. As upstream, a digits-only UA change can update
// the binding and both activity timestamps; an incompatible UA revokes the
// credential. For an unchanged UA, last_seen is eligible for refresh when at
// least a minute old. Unlike Python's background writer, Go attempts this
// best-effort write inline with the request context, without changing updated_at.
func (s Store) AuthenticateRequest(ctx context.Context, token, ua string, now time.Time) (Principal, error) {
	return s.authenticate(ctx, token, &ua, now, false)
}

// AuthenticateDiscovery checks bearer validity and User-Agent binding without
// extending, rebinding, or deleting a session based on a metadata request.
func (s Store) AuthenticateDiscovery(ctx context.Context, token, ua string, now time.Time) (Principal, error) {
	return s.authenticate(ctx, token, &ua, now, true)
}

func (s Store) authenticate(ctx context.Context, token string, ua *string, now time.Time, readOnly bool) (Principal, error) {
	token = strings.TrimSpace(token)
	if token == "" {
		return Principal{}, ErrTokenMissing
	}
	if !opaqueToken(token) {
		return Principal{}, ErrTokenInvalid
	}
	if s.DB == nil {
		return Principal{}, ErrNoDB
	}

	sum := sha256.Sum256([]byte(token))
	digest := hex.EncodeToString(sum[:])
	cutoff := idleCutoff(now)
	for attempt := 0; attempt < 2; attempt++ {
		var p Principal
		var seen int64
		var storedDigest, storedUA string
		var err error
		if ua == nil {
			err = s.DB.QueryRowContext(ctx, lookupBearer, digest).Scan(&p.SessionID, &p.UserID, &p.Role, &seen, &storedDigest)
		} else {
			err = s.DB.QueryRowContext(ctx, lookupRequestBearer, digest).Scan(&p.SessionID, &p.UserID, &p.Role, &seen, &storedDigest, &storedUA)
		}
		if errors.Is(err, sql.ErrNoRows) {
			return Principal{}, ErrTokenInvalid
		}
		if err != nil {
			return Principal{}, fmt.Errorf("lookup session bearer: %w", err)
		}
		if subtle.ConstantTimeCompare([]byte(storedDigest), []byte(digest)) != 1 {
			return Principal{}, ErrTokenInvalid
		}
		if readOnly && seen <= cutoff {
			return Principal{}, ErrTokenExpired
		}
		if seen > cutoff {
			if p.Role != "admin" && p.Role != "user" {
				return Principal{}, ErrTokenInvalid
			}
			if ua == nil {
				return p, nil
			}
			if storedUA == *ua {
				if ts := now.Unix(); !readOnly && seen <= ts-activityIntervalSeconds {
					// A missed refresh (including a concurrent revoke or
					// refresh) does not change the lookup's auth result.
					if _, err := s.DB.ExecContext(ctx, updateBearerActivity, ts, p.SessionID, digest, cutoff, ts); err != nil {
						log.Printf("session activity refresh failed (%T)", err)
					}
				}
				return p, nil
			}
			if uaDigits.ReplaceAllString(storedUA, "") != uaDigits.ReplaceAllString(*ua, "") {
				if !readOnly {
					if _, err := s.DB.ExecContext(ctx, deleteMismatchedBearer, p.SessionID, digest); err != nil {
						return Principal{}, fmt.Errorf("revoke mismatched bearer session: %w", err)
					}
				}
				return Principal{}, ErrUserAgentMismatch
			}
			if readOnly {
				return p, nil
			}
			result, err := s.DB.ExecContext(ctx, updateBearerUA, *ua, now.Unix(), now.Unix(), p.SessionID, digest, cutoff, storedUA)
			if err != nil {
				return Principal{}, fmt.Errorf("update bearer user agent: %w", err)
			}
			updated, err := result.RowsAffected()
			if err != nil {
				return Principal{}, fmt.Errorf("read bearer user agent update count: %w", err)
			}
			if updated > 0 {
				return p, nil
			}
			// Another request may have updated the binding first. Recheck
			// once rather than overwriting a binding we did not validate.
			continue
		}

		result, err := s.DB.ExecContext(ctx, deleteExpiredBearer, p.SessionID, digest, cutoff)
		if err != nil {
			return Principal{}, fmt.Errorf("delete expired bearer session: %w", err)
		}
		deleted, err := result.RowsAffected()
		if err != nil {
			return Principal{}, fmt.Errorf("read expired bearer deletion count: %w", err)
		}
		if deleted > 0 {
			return Principal{}, ErrTokenExpired
		}
		// A writer may have refreshed activity after the lookup, or the
		// credential may have been revoked. Read once more to distinguish.
	}
	return Principal{}, ErrTokenInvalid
}

func opaqueToken(token string) bool {
	if len(token) != 43 {
		return false
	}
	for i := 0; i < len(token); i++ {
		c := token[i]
		if !(c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}
