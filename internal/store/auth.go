package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-sql-driver/mysql"
	"golang.org/x/crypto/argon2"
)

const (
	ErrBadCredentials    Error = "invalid email or password"
	ErrEmailTaken        Error = "email is already taken"
	ErrLegacyUnavailable Error = "legacy session not found or already exchanged"
	ErrLegacyConflict    Error = "legacy session changed or was revoked during exchange"
)

const (
	lookupLoginUser = `SELECT id, password FROM users WHERE email = ?`
	// Verify the password without holding database locks. Insert only if the
	// user still matches the email and exact hash that were verified.
	insertLoginSession = `INSERT INTO sessions (uid, ua, ip, last_login, last_seen, added_at, updated_at, token_hash)
SELECT id, ?, ?, ?, ?, ?, ?, ? FROM users WHERE id = ? AND email = ? AND CAST(password AS BINARY) = CAST(? AS BINARY)`

	lookupRegistrationEmail = `SELECT id FROM users WHERE email = ?`
	insertRegisteredUser    = `INSERT INTO users (name, surname, email, password, role, added_at, updated_at)
VALUES (?, ?, ?, ?, 'user', ?, ?)`
	insertRegisteredSession = `INSERT INTO sessions (uid, ua, ip, last_login, last_seen, added_at, updated_at, token_hash)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)`

	lookupLegacySession    = `SELECT ua, last_seen, token_hash FROM sessions WHERE id = ? AND uid = ?`
	unexchangedSession     = ` WHERE id = ? AND uid = ? AND token_hash IS NULL`
	sameLegacyUA           = ` AND CAST(ua AS BINARY) = CAST(? AS BINARY)`
	deleteExpiredLegacy    = `DELETE FROM sessions` + unexchangedSession + ` AND last_seen <= ?`
	deleteMismatchedLegacy = `DELETE FROM sessions` + unexchangedSession + ` AND last_seen > ?` + sameLegacyUA
	convertLegacySession   = `UPDATE sessions SET token_hash = ?, ua = ?, ip = ?, last_login = ?, last_seen = ?, updated_at = ?` +
		unexchangedSession + ` AND last_seen > ?` + sameLegacyUA
	deleteLogoutSession = `DELETE FROM sessions WHERE id = ? AND uid = ? AND token_hash IS NOT NULL`
)

// Login verifies the stored password and creates a new, opaque bearer session.
// The caller validates and normalizes email according to the request schema.
func (s Store) Login(ctx context.Context, email, password, ua, ip string, now time.Time) (string, error) {
	if !validCredentialLength(email, 255) || !validCredentialLength(password, 128) {
		return "", ErrBadCredentials
	}
	if s.DB == nil {
		return "", ErrNoDB
	}
	email = strings.ToLower(email)
	var userID int64
	var hash string
	err := s.DB.QueryRowContext(ctx, lookupLoginUser, email).Scan(&userID, &hash)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("lookup login user: %w", err)
	}
	if errors.Is(err, sql.ErrNoRows) {
		// Use the same class of work for a missing user as a normal password
		// mismatch, without ever allowing this placeholder to authenticate.
		hash = dummyPasswordHash
	}
	params, ok := parsePasswordHash(hash)
	if !ok {
		return "", ErrBadCredentials
	}
	if err := acquirePasswordWork(ctx); err != nil {
		return "", err
	}
	match := params.matches(password)
	<-passwordWork
	if !match || userID <= 0 {
		return "", ErrBadCredentials
	}

	token, digest := newSessionBearer()
	ts := now.Unix()
	res, err := s.DB.ExecContext(ctx, insertLoginSession, ua, ip, ts, ts, ts, ts, digest, userID, email, hash)
	if err != nil {
		return "", fmt.Errorf("insert login session: %w", err)
	}
	if err := expectOneAuthRow(res, "insert login session", ErrBadCredentials); err != nil {
		return "", err
	}
	return token, nil
}

// Register stores a new user and that user's first session in one transaction.
// The caller validates the request fields and normalizes the email address.
func (s Store) Register(ctx context.Context, name, surname, email, password, ua, ip string, now time.Time) (int64, string, error) {
	if !validCredentialLength(name, 64) || !validCredentialLength(surname, 64) ||
		!validCredentialLength(email, 255) || !validCredentialLength(password, 128) {
		return 0, "", ErrBadCredentials
	}
	if s.DB == nil {
		return 0, "", ErrNoDB
	}
	email = strings.ToLower(email)
	var existingID int64
	switch err := s.DB.QueryRowContext(ctx, lookupRegistrationEmail, email).Scan(&existingID); {
	case err == nil:
		return 0, "", ErrEmailTaken
	case !errors.Is(err, sql.ErrNoRows):
		return 0, "", fmt.Errorf("lookup registration email: %w", err)
	}
	if err := acquirePasswordWork(ctx); err != nil {
		return 0, "", err
	}
	hash := hashRegistrationPassword(password)
	<-passwordWork

	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return 0, "", fmt.Errorf("begin registration: %w", err)
	}
	defer tx.Rollback()

	ts := now.Unix()
	res, err := tx.ExecContext(ctx, insertRegisteredUser, name, surname, email, hash, ts, ts)
	if err != nil {
		var dbErr *mysql.MySQLError
		if errors.As(err, &dbErr) && dbErr.Number == 1062 {
			return 0, "", ErrEmailTaken
		}
		return 0, "", fmt.Errorf("insert registered user: %w", err)
	}
	userID, err := res.LastInsertId()
	if err != nil {
		return 0, "", fmt.Errorf("read registered user ID: %w", err)
	}
	if userID <= 0 {
		return 0, "", errors.New("insert registered user: invalid generated ID")
	}

	if err := guardDirectGrantEmail(ctx, tx, nil, email); err != nil {
		return 0, "", err
	}
	token, digest := newSessionBearer()
	res, err = tx.ExecContext(ctx, insertRegisteredSession, userID, ua, ip, ts, ts, ts, ts, digest)
	if err != nil {
		return 0, "", fmt.Errorf("insert registration session: %w", err)
	}
	if err := expectOneAuthRow(res, "insert registration session", nil); err != nil {
		return 0, "", err
	}
	if err := tx.Commit(); err != nil {
		return 0, "", fmt.Errorf("commit registration: %w", err)
	}
	return userID, token, nil
}

// RefreshLegacy converts a legacy session once, preserving its ID and creation
// time. The caller must pass IDs from a verified legacy refresh JWT, not from
// request data. Each mutation rechecks the state used to decide it, so neither
// a concurrent exchange nor a revoke can be undone by this request.
func (s Store) RefreshLegacy(ctx context.Context, userID, sessionID int64, ua, ip string, now time.Time) (string, error) {
	if userID <= 0 || sessionID <= 0 {
		return "", ErrLegacyUnavailable
	}
	if s.DB == nil {
		return "", ErrNoDB
	}
	var storedUA string
	var lastSeen int64
	var storedDigest sql.NullString
	err := s.DB.QueryRowContext(ctx, lookupLegacySession, sessionID, userID).Scan(&storedUA, &lastSeen, &storedDigest)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && storedDigest.Valid) {
		return "", ErrLegacyUnavailable
	}
	if err != nil {
		return "", fmt.Errorf("lookup legacy session: %w", err)
	}

	cutoff := idleCutoff(now)
	if lastSeen <= cutoff {
		return "", s.revokeLegacy(ctx, ErrTokenExpired, deleteExpiredLegacy, sessionID, userID, cutoff)
	}
	if uaDigits.ReplaceAllString(storedUA, "") != uaDigits.ReplaceAllString(ua, "") {
		return "", s.revokeLegacy(ctx, ErrUserAgentMismatch, deleteMismatchedLegacy, sessionID, userID, cutoff, storedUA)
	}

	token, digest := newSessionBearer()
	ts := now.Unix()
	res, err := s.DB.ExecContext(ctx, convertLegacySession, digest, ua, ip, ts, ts, ts, sessionID, userID, cutoff, storedUA)
	if err != nil {
		return "", fmt.Errorf("convert legacy session: %w", err)
	}
	if err := expectOneAuthRow(res, "convert legacy session", ErrLegacyConflict); err != nil {
		return "", err
	}
	return token, nil
}

func (s Store) revokeLegacy(ctx context.Context, reason error, query string, args ...any) error {
	res, err := s.DB.ExecContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("revoke legacy session: %w", err)
	}
	if err := expectOneAuthRow(res, "revoke legacy session", ErrLegacyConflict); err != nil {
		return err
	}
	return reason
}

// Logout removes only the authenticated opaque session from the principal.
// A concurrent revocation is harmless. Pass only a trusted Principal.
func (s Store) Logout(ctx context.Context, p Principal) error {
	if p.UserID <= 0 || p.SessionID <= 0 {
		return ErrTokenInvalid
	}
	if s.DB == nil {
		return ErrNoDB
	}
	if _, err := s.DB.ExecContext(ctx, deleteLogoutSession, p.SessionID, p.UserID); err != nil {
		return fmt.Errorf("delete logout session: %w", err)
	}
	return nil
}

func expectOneAuthRow(res sql.Result, operation string, zeroRows error) error {
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("%s: read affected row count: %w", operation, err)
	}
	if n == 1 {
		return nil
	}
	if n == 0 && zeroRows != nil {
		return zeroRows
	}
	return fmt.Errorf("%s: expected one row, got %d", operation, n)
}

func newSessionBearer() (token, digest string) {
	var secret [32]byte
	rand.Read(secret[:])
	token = base64.RawURLEncoding.EncodeToString(secret[:])
	sum := sha256.Sum256([]byte(token))
	return token, hex.EncodeToString(sum[:])
}

func validCredentialLength(value string, maxRunes int) bool {
	return len(value) > 0 && len(value) <= utf8.UTFMax*maxRunes && utf8.ValidString(value) && utf8.RuneCountInString(value) <= maxRunes
}

const (
	// argon2-cffi PasswordHasher's default RFC 9106 low-memory profile.
	passwordMemory = 64 * 1024 // KiB
	passwordTime   = 3
	passwordLanes  = 4
	passwordSalt   = 16
	passwordKey    = 32

	dummyPasswordHash = "$argon2id$v=19$m=65536,t=3,p=4$AAAAAAAAAAAAAAAAAAAAAA$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
)

// Argon2 allocates an in-memory working area per call. Bound concurrent
// password work globally in addition to the per-hash limits below.
var passwordWork = make(chan struct{}, 2)

func acquirePasswordWork(ctx context.Context) error {
	select {
	case passwordWork <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-passwordWork
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func hashRegistrationPassword(password string) string {
	var salt [passwordSalt]byte
	rand.Read(salt[:])
	key := argon2.IDKey([]byte(password), salt[:], passwordTime, passwordMemory, passwordLanes, passwordKey)
	return fmt.Sprintf("$argon2id$v=%d$m=%d,t=%d,p=%d$%s$%s", argon2.Version, passwordMemory, passwordTime, passwordLanes,
		base64.RawStdEncoding.EncodeToString(salt[:]), base64.RawStdEncoding.EncodeToString(key))
}

type passwordHash struct {
	variant      string
	memory, time uint32
	lanes        uint8
	salt, key    []byte
}

func (p passwordHash) matches(password string) bool {
	derive := argon2.IDKey
	if p.variant == "argon2i" {
		derive = argon2.Key
	}
	actual := derive([]byte(password), p.salt, p.time, p.memory, p.lanes, uint32(len(p.key)))
	return subtle.ConstantTimeCompare(actual, p.key) == 1
}

func parsePasswordHash(encoded string) (p passwordHash, ok bool) {
	if len(encoded) > 255 || strings.ContainsAny(encoded, "\r\n") {
		return p, false
	}
	parts := strings.Split(encoded, "$")
	if len(parts) != 6 || parts[0] != "" || (parts[1] != "argon2id" && parts[1] != "argon2i") || parts[2] != "v=19" {
		return p, false
	}
	params := strings.Split(parts[3], ",")
	if len(params) != 3 {
		return p, false
	}
	m, mok := passwordParameter(params[0], "m=")
	t, tok := passwordParameter(params[1], "t=")
	lanes, lok := passwordParameter(params[2], "p=")
	// Include the older cffi profile (100 MiB, t=2, p=8), but don't let an
	// invalid or corrupted stored hash request unbounded work or panic Go.
	if !mok || !tok || !lok || lanes == 0 || lanes > 16 || m < 8*lanes || m > 128*1024 || t == 0 || t > 6 || m*t > 384*1024 {
		return p, false
	}
	b64 := base64.RawStdEncoding.Strict()
	salt, err := b64.DecodeString(parts[4])
	if err != nil || len(salt) < 8 || len(salt) > 64 {
		return p, false
	}
	key, err := b64.DecodeString(parts[5])
	if err != nil || len(key) < 16 || len(key) > 64 {
		return p, false
	}
	return passwordHash{variant: parts[1], memory: m, time: t, lanes: uint8(lanes), salt: salt, key: key}, true
}

func passwordParameter(raw, prefix string) (uint32, bool) {
	digits, ok := strings.CutPrefix(raw, prefix)
	if !ok || digits == "" {
		return 0, false
	}
	for _, c := range digits {
		if c < '0' || c > '9' {
			return 0, false
		}
	}
	n, err := strconv.ParseUint(digits, 10, 32)
	return uint32(n), err == nil
}
