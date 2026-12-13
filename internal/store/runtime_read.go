package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/url"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/zerolink-m/cursedapi-go/filtering"
	"github.com/zerolink-m/zerohome-go/internal/listquery"
)

// RuntimeQuery contains the parsed paging and key/field-only comparisons for
// runtime configuration collections. Terms are combined with AND.
type RuntimeQuery struct {
	Limit, Offset int
	Sort          []filtering.SortTerm
	Search        []listquery.SearchTerm
}

func (q RuntimeQuery) Match(row map[string]string) bool {
	for _, term := range q.Search {
		actual, ok := row[term.Field]
		if !ok || !matchRuntimeTerm(actual, term) {
			return false
		}
	}
	return true
}

func matchRuntimeTerm(actual string, term listquery.SearchTerm) bool {
	if term.Method == "equals" || term.Method == "exactly" {
		return actual == term.Value
	}
	// Use SQLite's ASCII-only case folding for LIKE, as in session reads.
	fold := func(s string) string {
		return strings.Map(func(r rune) rune {
			if r >= 'A' && r <= 'Z' {
				return r + ('a' - 'A')
			}
			return r
		}, s)
	}
	actual, expected := fold(actual), fold(term.Value)
	switch term.Method {
	case "include":
		return strings.Contains(actual, expected)
	case "starts":
		return strings.HasPrefix(actual, expected)
	case "ends":
		return strings.HasSuffix(actual, expected)
	case "exclude":
		return !strings.Contains(actual, expected)
	}
	return false
}

const ErrGlobalSettingNotFound Error = "global setting not found"

const errInvalidGlobalSetting Error = "invalid stored global setting"

type settingKind uint8

const (
	settingBool settingKind = iota + 1
	settingInt
	settingFloat
	settingText
	settingHTTP
	settingSTUN
	settingTURN
	settingTURNS
	settingSecretText
	settingSecretInt
)

// Only the explicitly classified global fields from Python Settings are
// readable. Bootstrap, node-local, unknown and future fields are not exposed.
// Keep the classification in sync with global_fields and _is_secret_setting
// in runtime_configuration.py. In particular TOKEN includes the legacy TTLs.
var globalSettingKinds = map[string]settingKind{
	"CLUSTER_ENABLED":                         settingBool,
	"CLUSTER_MEDIA_IDLE_TIMEOUT_SECONDS":      settingFloat,
	"CLUSTER_MEDIA_UNSUBSCRIBE_GRACE_SECONDS": settingFloat,
	"CLUSTER_SECRET":                          settingSecretText,
	"CONNECTION_SYNC_ENABLED":                 settingBool,
	"CONNECTION_SYNC_INTERVAL_SECONDS":        settingInt,
	"HEALTHCHECK_ENABLED":                     settingBool,
	"HEALTHCHECK_INTERVAL_SECONDS":            settingInt,
	"HEALTHCHECK_TCP_TIMEOUT_SECONDS":         settingFloat,
	"HLS_CLEANUP_INTERVAL":                    settingInt,
	"HLS_ENABLED":                             settingBool,
	"HLS_IDLE_TIMEOUT_SECONDS":                settingInt,
	"HLS_PLAYLIST_SIZE":                       settingInt,
	"HLS_SEGMENT_DURATION":                    settingInt,
	"HLS_SEGMENT_MAX_AGE":                     settingInt,
	"HLS_STALL_SECONDS":                       settingFloat,
	"HLS_START_TIMEOUT_SECONDS":               settingFloat,
	"INGEST_ENABLED":                          settingBool,
	"JWT_ALGORITHM":                           settingText,
	"JWT_SECRET_ACCESS":                       settingSecretText,
	"JWT_SECRET_ACCESS_ADMIN":                 settingSecretText,
	"JWT_SECRET_SESSION":                      settingSecretText,
	"JWT_SECRET_SHARE":                        settingSecretText,
	"LEASE_RENEW_INTERVAL_SECONDS":            settingInt,
	"LEASE_TTL_SECONDS":                       settingInt,
	"LOGGING_LEVEL":                           settingText,
	"LOGGING_SCOPE":                           settingText,
	"MOTION_CLEANUP_ENABLED":                  settingBool,
	"MOTION_COOLDOWN_SECONDS":                 settingInt,
	"MOTION_DEBUG_LOG":                        settingBool,
	"MOTION_DETECTION_ENABLED":                settingBool,
	"NODE_HEARTBEAT_INTERVAL_SECONDS":         settingInt,
	"NOTIFY_ENABLED":                          settingBool,
	"NOTIFY_JOB_RETENTION_DAYS":               settingInt,
	"ONVIF_AUTH_BACKOFF_SECONDS":              settingInt,
	"ONVIF_TIMEOUT_SECONDS":                   settingFloat,
	"S3_ACCESS_KEY":                           settingSecretText,
	"S3_BUCKET":                               settingText,
	"S3_ENDPOINT":                             settingHTTP,
	"S3_REGION":                               settingText,
	"S3_SECRET_KEY":                           settingSecretText,
	"SESSION_CLEANUP_ENABLED":                 settingBool,
	"SESSION_TOKEN_TTL_SECONDS":               settingSecretInt,
	"SHARE_TOKEN_MAX_TTL_SECONDS":             settingSecretInt,
	"SHARE_TOKEN_MIN_TTL_SECONDS":             settingSecretInt,
	"STARTUP_WARMUP_ENABLED":                  settingBool,
	"STARTUP_WARMUP_TIMEOUT_SECONDS":          settingFloat,
	"STORAGE_BACKEND":                         settingText,
	"STREAM_IDLE_TIMEOUT_SECONDS":             settingInt,
	"SWITCH_SYNC_ENABLED":                     settingBool,
	"SWITCH_SYNC_INTERVAL_SECONDS":            settingInt,
	"SWITCH_TIMEOUT_SECONDS":                  settingFloat,
	"TELEGRAM_API_BASE":                       settingHTTP,
	"TUYA_EVENTS_ENABLED":                     settingBool,
	"WEBRTC_AUDIO_ENABLED":                    settingBool,
	"WEBRTC_ENABLED":                          settingBool,
	"WEBRTC_HIDE_PRIVATE_CANDIDATES":          settingBool,
	"WEBRTC_STUN_SERVER":                      settingSTUN,
	"WEBRTC_TURNS_SERVER":                     settingTURNS,
	"WEBRTC_TURN_CREDENTIAL_TTL_SECONDS":      settingInt,
	"WEBRTC_TURN_SECRET":                      settingSecretText,
	"WEBRTC_TURN_SERVER":                      settingTURN,
}

// GlobalSetting is the administrator API projection, never the raw database
// row. The private fields prevent constructing unchecked values.
type GlobalSetting struct {
	key   string
	value any
}

type configuredSetting struct {
	Configured bool `json:"configured"`
}

func (s GlobalSetting) MarshalJSON() ([]byte, error) {
	if s.value == nil {
		return nil, errInvalidGlobalSetting
	}
	return json.Marshal(struct {
		Key   string `json:"key"`
		Value any    `json:"value"`
	}{s.key, s.value})
}

// ProjectGlobalSetting validates the scalar expected for a known setting and
// discards raw secrets, preserving only whether they are configured.
func ProjectGlobalSetting(key string, raw []byte) (GlobalSetting, error) {
	kind, known := globalSettingKinds[key]
	if !known {
		return GlobalSetting{}, ErrGlobalSettingNotFound
	}
	raw = bytes.Trim(raw, " \t\r\n")
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) || !utf8.Valid(raw) {
		return GlobalSetting{}, errInvalidGlobalSetting
	}
	out := GlobalSetting{key: key}
	var err error
	switch kind {
	case settingBool:
		var value bool
		err = json.Unmarshal(raw, &value)
		out.value = value
	case settingInt, settingSecretInt:
		var value int64
		err = json.Unmarshal(raw, &value)
		out.value = value
		if kind == settingSecretInt {
			out.value = configuredSetting{value != 0}
		}
	case settingFloat:
		var value float64
		err = json.Unmarshal(raw, &value)
		out.value = value
	case settingText, settingHTTP, settingSTUN, settingTURN, settingTURNS, settingSecretText:
		var value string
		err = json.Unmarshal(raw, &value)
		out.value = value
		if kind == settingSecretText {
			out.value = configuredSetting{strings.TrimFunc(value, func(r rune) bool {
				return unicode.IsSpace(r) || (r >= 0x1c && r <= 0x1f)
			}) != ""}
		} else if kind != settingText && !safeSettingEndpoint(kind, value) {
			return GlobalSetting{}, errInvalidGlobalSetting
		}
	default:
		return GlobalSetting{}, errInvalidGlobalSetting
	}
	if err != nil {
		return GlobalSetting{}, errInvalidGlobalSetting
	}
	return out, nil
}

// Connection endpoints are not intended to carry credentials. Refuse URL
// userinfo, fragments, unrecognized query options, and non-root HTTP paths
// (which may contain API keys). Standard ICE transport selectors are safe.
func safeSettingEndpoint(kind settingKind, value string) bool {
	value = strings.TrimSpace(value)
	if value == "" {
		return true
	}
	if strings.ContainsAny(value, "#\\") || strings.ContainsFunc(value, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) {
		return false
	}
	if kind == settingHTTP {
		u, err := url.Parse(value)
		return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Hostname() != "" &&
			u.User == nil && !u.ForceQuery && u.RawQuery == "" && (u.EscapedPath() == "" || u.EscapedPath() == "/")
	}
	scheme := map[settingKind]string{settingSTUN: "stun", settingTURN: "turn", settingTURNS: "turns"}[kind]
	address, ok := strings.CutPrefix(value, scheme+":")
	if !ok || strings.ContainsAny(address, "/%@") {
		return false
	}
	u, err := url.Parse("//" + address)
	return err == nil && u.Hostname() != "" && !u.ForceQuery &&
		(u.RawQuery == "" || (kind != settingSTUN && (u.RawQuery == "transport=udp" || u.RawQuery == "transport=tcp")))
}

const globalRevisionSQL = `SELECT revision FROM system_settings WHERE id = 1`
const globalSettingSQL = "SELECT `key`, value FROM global_settings WHERE CAST(`key` AS BINARY) "

func (s Store) GetGlobalSetting(ctx context.Context, p Principal, key string) (GlobalSetting, int64, error) {
	if p.UserID <= 0 || p.Role != "admin" {
		return GlobalSetting{}, 0, ErrForbidden
	}
	if _, ok := globalSettingKinds[key]; !ok {
		return GlobalSetting{}, 0, ErrGlobalSettingNotFound
	}
	if s.DB == nil {
		return GlobalSetting{}, 0, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return GlobalSetting{}, 0, err
	}
	defer tx.Rollback()
	var storedKey string
	var raw []byte
	err = tx.QueryRowContext(ctx, globalSettingSQL+"= CAST(? AS BINARY)", key).Scan(&storedKey, &raw)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && storedKey != key) {
		return GlobalSetting{}, 0, ErrGlobalSettingNotFound
	}
	if err != nil {
		return GlobalSetting{}, 0, err
	}
	setting, err := ProjectGlobalSetting(storedKey, raw)
	if err != nil {
		return GlobalSetting{}, 0, err
	}
	revision, err := globalRevision(ctx, tx)
	if err != nil {
		return GlobalSetting{}, 0, err
	}
	if err := tx.Commit(); err != nil {
		return GlobalSetting{}, 0, err
	}
	return setting, revision, nil
}

// ListGlobalSettings applies search to known keys only, never to stored values.
// The result set is bounded by the fixed registry; count, page and revision
// all come from the same read-only snapshot.
func (s Store) ListGlobalSettings(ctx context.Context, p Principal, q RuntimeQuery) ([]GlobalSetting, int, int64, error) {
	if p.UserID <= 0 || p.Role != "admin" {
		return nil, 0, 0, ErrForbidden
	}
	if q.Limit < 1 || q.Limit > 255 || q.Offset < 0 {
		return nil, 0, 0, ErrInvalidPage
	}
	for _, sort := range q.Sort {
		if sort.Field != "key" {
			return nil, 0, 0, ErrInvalidSort
		}
	}
	if s.DB == nil {
		return nil, 0, 0, ErrNoDB
	}
	var keys []string
	for key := range globalSettingKinds {
		if q.Match(map[string]string{"key": key}) {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, 0, 0, err
	}
	defer tx.Rollback()
	items := make([]GlobalSetting, 0, min(q.Limit, len(keys)))
	total := 0
	if len(keys) > 0 {
		items, total, err = readGlobalPage(ctx, tx, keys, q, items)
		if err != nil {
			return nil, 0, 0, err
		}
	}
	revision, err := globalRevision(ctx, tx)
	if err != nil {
		return nil, 0, 0, err
	}
	if err := tx.Commit(); err != nil {
		return nil, 0, 0, err
	}
	return items, total, revision, nil
}

func readGlobalPage(ctx context.Context, tx *sql.Tx, keys []string, q RuntimeQuery, items []GlobalSetting) ([]GlobalSetting, int, error) {
	args := make([]any, len(keys))
	for i, key := range keys {
		args[i] = key
	}
	stmt := globalSettingSQL + "IN (?" + strings.Repeat(", ?", len(args)-1) + ") ORDER BY CAST(`key` AS BINARY)"
	if len(q.Sort) > 0 && q.Sort[0].Desc {
		stmt += " DESC"
	}
	rows, err := tx.QueryContext(ctx, stmt, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	total := 0
	for rows.Next() {
		var key string
		var raw sql.RawBytes
		if err := rows.Scan(&key, &raw); err != nil {
			return nil, 0, err
		}
		if _, ok := slices.BinarySearch(keys, key); !ok {
			return nil, 0, errInvalidGlobalSetting
		}
		if total >= q.Offset && len(items) < q.Limit {
			item, err := ProjectGlobalSetting(key, raw)
			if err != nil {
				return nil, 0, err
			}
			items = append(items, item)
		}
		total++
	}
	return items, total, rows.Err()
}

func globalRevision(ctx context.Context, tx *sql.Tx) (int64, error) {
	var revision int64
	err := tx.QueryRowContext(ctx, globalRevisionSQL).Scan(&revision)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return revision, err
}
