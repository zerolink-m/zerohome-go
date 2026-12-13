package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"math/big"
	"net/netip"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// NodeCapabilityPolicy preserves field presence and JSON types until the
// transaction can validate them against the node's stored capabilities.
type NodeCapabilityPolicy struct {
	Name   string
	Values map[string]any
}

type UnknownNodeCapabilitiesError struct{ Names []string }

func (*UnknownNodeCapabilitiesError) Error() string { return "Unknown node capability" }

type InvalidNodeCapabilityPolicyError struct{ Name, Reason string }

func (e *InvalidNodeCapabilityPolicyError) Error() string { return e.Reason + ": " + e.Name }

const (
	ErrInvalidNodeConfiguration Error = "invalid node configuration"
	ErrUnknownNodeSetting       Error = "unknown or non-node setting"
	ErrNodeSettingNotWritable   Error = "node setting is not writable"
)

const (
	ensureNodeRevisionSQL = `INSERT INTO system_settings (id, revision, updated_at) VALUES (1, 0, ?) ON DUPLICATE KEY UPDATE id = id`
	lockNodeRevisionSQL   = `SELECT revision FROM system_settings WHERE id = 1 FOR UPDATE`
	lockPatchNodeSQL      = `SELECT node_id FROM nodes WHERE node_id = ? FOR UPDATE`
	lockNodeSettingsSQL   = "SELECT `key`, value FROM node_settings WHERE node_id = ? FOR UPDATE"
	lockGlobalSettingsSQL = "SELECT `key`, value FROM global_settings FOR UPDATE"
	lockCapabilitiesSQL   = `SELECT capability, supported FROM node_capabilities WHERE node_id = ? FOR UPDATE`
	updateNodeRevisionSQL = `UPDATE system_settings SET revision = ?, updated_at = ? WHERE id = 1`
	insertNodeSettingSQL  = "INSERT INTO node_settings (node_id, `key`, value) VALUES (?, ?, ?)"
	updateNodeSettingSQL  = "UPDATE node_settings SET value = ? WHERE node_id = ? AND CAST(`key` AS BINARY) = CAST(? AS BINARY)"
)

// PatchNodeSettings changes only allowlisted independent scalar settings. The
// returned map uses the same public projection as GET, not the raw locked rows.
func (s Store) PatchNodeSettings(ctx context.Context, p Principal, id string, patch map[string]any, now time.Time) (map[string]json.RawMessage, int64, error) {
	if p.Role != "admin" || p.UserID <= 0 {
		return nil, 0, ErrForbidden
	}
	if s.DB == nil {
		return nil, 0, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, 0, err
	}
	defer tx.Rollback()
	nodeID, revision, err := lockNodePatch(ctx, tx, id, now)
	if err != nil {
		return nil, 0, err
	}
	keys, values, err := validateNodeSettingsPatch(patch)
	if err != nil {
		return nil, 0, err
	}
	node, err := readLockedSettings(ctx, tx, lockNodeSettingsSQL, nodeID)
	if err != nil {
		return nil, 0, err
	}
	global, err := readLockedSettings(ctx, tx, lockGlobalSettingsSQL)
	if err != nil {
		return nil, 0, err
	}
	existing := make(map[string]bool, len(keys))
	for _, key := range keys {
		_, existing[key] = node[key]
		node[key] = values[key]
	}
	if !validStoredNodeConfiguration(global, node) {
		return nil, 0, ErrInvalidNodeConfiguration
	}
	if _, err := readLockedCapabilities(ctx, tx, nodeID); err != nil {
		return nil, 0, err
	}
	for _, key := range keys {
		value := string(values[key])
		if existing[key] {
			_, err = tx.ExecContext(ctx, updateNodeSettingSQL, value, nodeID, key)
		} else {
			_, err = tx.ExecContext(ctx, insertNodeSettingSQL, nodeID, key, value)
		}
		if err != nil {
			return nil, 0, err
		}
	}
	revision, err = bumpNodePatchRevision(ctx, tx, revision, now)
	if err != nil {
		return nil, 0, err
	}
	for key, value := range node {
		if !publicNodeSetting(key, value) {
			delete(node, key)
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, 0, err
	}
	return node, revision, nil
}

func validateNodeSettingsPatch(patch map[string]any) ([]string, map[string]json.RawMessage, error) {
	keys := make([]string, 0, len(patch))
	for key := range patch {
		if _, known := nodePatchSettingKinds[key]; !known {
			return nil, nil, ErrUnknownNodeSetting
		}
		keys = append(keys, key)
	}
	for _, key := range keys {
		if !writableNodeSetting(key) {
			return nil, nil, ErrNodeSettingNotWritable
		}
	}
	sort.Strings(keys)
	values := make(map[string]json.RawMessage, len(keys))
	for _, key := range keys {
		number, ok := patch[key].(json.Number)
		if !ok || !json.Valid([]byte(number)) {
			return nil, nil, ErrInvalidNodeConfiguration
		}
		var scalar any
		var err error
		switch nodePatchSettingKinds[key] {
		case settingInt:
			scalar, err = number.Int64()
		case settingFloat:
			scalar, err = number.Float64()
		default:
			return nil, nil, ErrNodeSettingNotWritable
		}
		if err != nil {
			return nil, nil, ErrInvalidNodeConfiguration
		}
		encoded, err := json.Marshal(scalar) // also rejects non-finite floats
		if err != nil {
			return nil, nil, ErrInvalidNodeConfiguration
		}
		values[key] = encoded
	}
	return keys, values, nil
}

// Pinned Python Settings gives these node knobs scalar types without extra
// bounds or cross-field validators. Use canonical JSON numbers, not Pydantic
// coercions. Exclude paths/binaries, cluster addressing (including its peer
// dial fallback port), the WebRTC public-IP/UDP-range group, and the ingest
// restart window (its endpoints are used together by the supervisor).
func writableNodeSetting(key string) bool {
	switch key {
	case "INGEST_MAX_BUFFER_BYTES", "INGEST_SNAPSHOT_MAX_PARALLEL", "INGEST_MOTION_RESTART_ATTEMPTS",
		"INGEST_STALL_SECONDS", "INGEST_BACKOFF_MAX_SECONDS", "INGEST_STOP_TIMEOUT_SECONDS",
		"INGEST_IDLE_TRANSCODE_LINGER_SECONDS", "INGEST_HUB_WAIT_SECONDS", "INGEST_TRANSCODE_STALL_SECONDS",
		"INGEST_SNAPSHOT_HUB_WAIT_SECONDS", "INGEST_SNAPSHOT_TIMEOUT_SECONDS",
		"INGEST_MOTION_FIRST_FRAME_TIMEOUT_SECONDS", "INGEST_MOTION_STALL_SECONDS", "INGEST_MOTION_MAX_FRAME_AGE_SECONDS",
		"WEBRTC_MAX_BITRATE", "WEBRTC_ICE_TIMEOUT_SECONDS", "WEBRTC_FIRST_FRAME_TIMEOUT_SECONDS",
		"WEBRTC_STALL_SECONDS", "WEBRTC_MAX_LATENCY_MS":
		return true
	default:
		return false
	}
}

// PatchNodeCapabilities locks the shared revision first, as the Python
// configuration writers do, and commits the edits and revision together.
func (s Store) PatchNodeCapabilities(ctx context.Context, p Principal, id string, policies []NodeCapabilityPolicy, now time.Time) (map[string]NodeCapability, int64, error) {
	if p.Role != "admin" || p.UserID <= 0 {
		return nil, 0, ErrForbidden
	}
	if s.DB == nil {
		return nil, 0, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, 0, err
	}
	defer tx.Rollback()
	nodeID, revision, err := lockNodePatch(ctx, tx, id, now)
	if err != nil {
		return nil, 0, err
	}
	node, err := readLockedSettings(ctx, tx, lockNodeSettingsSQL, nodeID)
	if err != nil {
		return nil, 0, err
	}
	global, err := readLockedSettings(ctx, tx, lockGlobalSettingsSQL)
	if err != nil {
		return nil, 0, err
	}
	if !validStoredNodeConfiguration(global, node) {
		return nil, 0, ErrInvalidNodeConfiguration
	}

	supported, err := readLockedCapabilities(ctx, tx, nodeID)
	if err != nil {
		return nil, 0, err
	}
	changes, err := validateNodeCapabilityPolicies(policies, supported)
	if err != nil {
		return nil, 0, err
	}
	for _, change := range changes {
		if _, err := tx.ExecContext(ctx, change.query, change.args(nodeID)...); err != nil {
			return nil, 0, err
		}
	}
	revision, err = bumpNodePatchRevision(ctx, tx, revision, now)
	if err != nil {
		return nil, 0, err
	}
	capabilities, err := readPatchedCapabilities(ctx, tx, nodeID)
	if err != nil {
		return nil, 0, err
	}
	if err := tx.Commit(); err != nil {
		return nil, 0, err
	}
	return capabilities, revision, nil
}

func lockNodePatch(ctx context.Context, tx *sql.Tx, id string, now time.Time) (string, int64, error) {
	// Use a single upsert to acquire the singleton lock even on an empty DB;
	// two concurrent requests must not both try to insert after a gap read.
	if _, err := tx.ExecContext(ctx, ensureNodeRevisionSQL, now.Unix()); err != nil {
		return "", 0, err
	}
	var revision int64
	if err := tx.QueryRowContext(ctx, lockNodeRevisionSQL).Scan(&revision); err != nil {
		return "", 0, err
	}
	var nodeID string
	if err := tx.QueryRowContext(ctx, lockPatchNodeSQL, id).Scan(&nodeID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", 0, ErrNodeNotFound
		}
		return "", 0, err
	}
	return nodeID, revision, nil
}

func bumpNodePatchRevision(ctx context.Context, tx *sql.Tx, revision int64, now time.Time) (int64, error) {
	if revision < 0 || revision == math.MaxInt64 {
		return 0, errors.New("system settings revision out of range")
	}
	revision++ // Python bumps the revision even for empty and unchanged patches.
	updated, err := tx.ExecContext(ctx, updateNodeRevisionSQL, revision, now.Unix())
	if err != nil {
		return 0, err
	}
	n, err := updated.RowsAffected()
	if err != nil {
		return 0, err
	}
	if n != 1 {
		return 0, errors.New("system settings revision update did not affect the singleton")
	}
	return revision, nil
}

const readPatchedCapabilitiesSQL = `SELECT capability, supported, enabled, capacity FROM node_capabilities WHERE node_id = ? ORDER BY capability`

func readPatchedCapabilities(ctx context.Context, tx *sql.Tx, id string) (map[string]NodeCapability, error) {
	rows, err := tx.QueryContext(ctx, readPatchedCapabilitiesSQL, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	caps := make(map[string]NodeCapability)
	for rows.Next() {
		var name string
		var capability NodeCapability
		if err := rows.Scan(&name, &capability.Supported, &capability.Enabled, &capability.Capacity); err != nil {
			return nil, err
		}
		caps[name] = capability
	}
	return caps, rows.Err()
}

func readLockedSettings(ctx context.Context, tx *sql.Tx, query string, args ...any) (map[string]json.RawMessage, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	settings := map[string]json.RawMessage{}
	for rows.Next() {
		var key string
		var value []byte
		if err := rows.Scan(&key, &value); err != nil {
			return nil, err
		}
		settings[key] = value
	}
	return settings, rows.Err()
}

func readLockedCapabilities(ctx context.Context, tx *sql.Tx, id string) (map[string]bool, error) {
	rows, err := tx.QueryContext(ctx, lockCapabilitiesSQL, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	caps := map[string]bool{}
	for rows.Next() {
		var name string
		var supported bool
		if err := rows.Scan(&name, &supported); err != nil {
			return nil, err
		}
		caps[name] = supported
	}
	return caps, rows.Err()
}

type nodeCapabilityChange struct {
	name, query string
	values      []any
}

func (c nodeCapabilityChange) args(id string) []any { return append(c.values, id, c.name) }

func validateNodeCapabilityPolicies(policies []NodeCapabilityPolicy, supported map[string]bool) ([]nodeCapabilityChange, error) {
	var unknown []string
	for _, p := range policies {
		if _, ok := supported[p.Name]; !ok {
			unknown = append(unknown, p.Name)
		}
	}
	if len(unknown) != 0 {
		sort.Strings(unknown)
		return nil, &UnknownNodeCapabilitiesError{Names: unknown}
	}
	var changes []nodeCapabilityChange
	var capacityOverflow bool
	for _, p := range policies {
		for key := range p.Values {
			if key != "enabled" && key != "capacity" {
				return nil, &InvalidNodeCapabilityPolicyError{p.Name, "Invalid capability policy"}
			}
		}
		c := nodeCapabilityChange{name: p.Name}
		var columns []string
		if value, present := p.Values["enabled"]; present {
			enabled, ok := value.(bool)
			if !ok || (enabled && !supported[p.Name]) {
				return nil, &InvalidNodeCapabilityPolicyError{p.Name, "Capability is not supported or enabled is invalid"}
			}
			columns = append(columns, "enabled = ?")
			c.values = append(c.values, enabled)
		}
		if value, present := p.Values["capacity"]; present {
			var capacity any
			if value != nil {
				n, ok := value.(json.Number)
				if !ok || strings.ContainsAny(n.String(), ".eE") || (strings.HasPrefix(n.String(), "-") && n != "-0") {
					return nil, &InvalidNodeCapabilityPolicyError{p.Name, "Invalid capability capacity"}
				}
				i, err := n.Int64()
				if err != nil || i > math.MaxInt32 {
					// Python accepts this as an int but MySQL rejects it on flush.
					capacityOverflow = true
				}
				capacity = i
			}
			columns = append(columns, "capacity = ?")
			c.values = append(c.values, capacity)
		}
		if len(columns) != 0 {
			c.query = `UPDATE node_capabilities SET ` + strings.Join(columns, ", ") + ` WHERE node_id = ? AND capability = ?`
			changes = append(changes, c)
		}
	}
	if capacityOverflow {
		return nil, errors.New("node capability capacity exceeds database range")
	}
	return changes, nil
}

// Validate the locked global + target-node candidate before either node PATCH
// writes anything, as in validate_runtime_settings in the pinned app. Missing
// rows use the Python defaults; unknown rows are ignored.
func validStoredNodeConfiguration(global, node map[string]json.RawMessage) bool {
	values := make(map[string]any, len(global)+len(node))
	for key, raw := range global {
		if kind, known := globalSettingKinds[key]; known {
			val, ok := decodeNodeRuntimeValue(raw, kind)
			if !ok {
				return false
			}
			values[key] = val
		}
	}
	for key, raw := range node {
		if kind, known := nodePatchSettingKinds[key]; known {
			val, ok := decodeNodeRuntimeValue(raw, kind)
			if !ok {
				return false
			}
			values[key] = val
		}
	}
	intVal := func(key string, fallback int64) *big.Int {
		if v, ok := values[key].(*big.Int); ok {
			return v
		}
		return big.NewInt(fallback)
	}
	floatVal := func(key string, fallback float64) float64 {
		if v, ok := values[key].(float64); ok {
			return v
		}
		return fallback
	}
	text := func(key, fallback string) string {
		if v, ok := values[key].(string); ok {
			return strings.TrimSpace(v)
		}
		return fallback
	}
	port := intVal("CLUSTER_MEDIA_PORT", 4700)
	renew, lease := intVal("LEASE_RENEW_INTERVAL_SECONDS", 10), intVal("LEASE_TTL_SECONDS", 30)
	if port.Sign() <= 0 || port.Cmp(big.NewInt(65535)) > 0 ||
		intVal("MOTION_COOLDOWN_SECONDS", 0).Sign() < 0 || intVal("NOTIFY_JOB_RETENTION_DAYS", 7).Sign() < 0 ||
		floatVal("CLUSTER_MEDIA_IDLE_TIMEOUT_SECONDS", 20) <= 0 ||
		renew.Sign() <= 0 || intVal("NODE_HEARTBEAT_INTERVAL_SECONDS", 10).Sign() <= 0 ||
		new(big.Int).Lsh(renew, 1).Cmp(lease) > 0 {
		return false
	}
	if values["CLUSTER_ENABLED"] == true {
		host := text("CLUSTER_MEDIA_HOST", "127.0.0.1")
		addr, _ := netip.ParseAddr(strings.Trim(host, "[]"))
		isLoopback := strings.EqualFold(strings.Trim(host, "[]"), "localhost") || addr.Unmap().IsLoopback()
		if host == "" || floatVal("CLUSTER_MEDIA_UNSUBSCRIBE_GRACE_SECONDS", 10) < 0 ||
			(!isLoopback && text("CLUSTER_SECRET", "") == "") {
			return false
		}
	}
	switch strings.ToLower(text("STORAGE_BACKEND", "local")) {
	case "local":
		return true
	case "s3":
		if text("S3_BUCKET", "") == "" || text("S3_ACCESS_KEY", "") == "" || text("S3_SECRET_KEY", "") == "" {
			return false
		}
		endpoint := strings.NewReplacer("\n", "", "\r", "", "\t", "").Replace(text("S3_ENDPOINT", ""))
		u, err := url.Parse(endpoint)
		return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Hostname() != "" && u.User == nil && u.RawQuery == "" && u.Fragment == ""
	default:
		return false
	}
}

var nodePatchSettingKinds = map[string]settingKind{
	"NODE_ADDRESS": settingText, "CACHE_DIR": settingText, "MOTION_FILES_DIR": settingText,
	"HLS_TEMP_DIR": settingText, "INGEST_REGISTRY_DIR": settingText, "CLUSTER_MEDIA_HOST": settingText,
	"WEBRTC_PUBLIC_IP": settingText, "FFMPEG_BINARY": settingText, "FFPROBE_BINARY": settingText,
	"CLUSTER_MEDIA_PORT": settingInt, "WEBRTC_UDP_PORT_MIN": settingInt, "WEBRTC_UDP_PORT_MAX": settingInt,
	"INGEST_MAX_BUFFER_BYTES": settingInt, "INGEST_SNAPSHOT_MAX_PARALLEL": settingInt,
	"INGEST_MOTION_RESTART_ATTEMPTS": settingInt, "WEBRTC_MAX_BITRATE": settingInt,
	"WEBRTC_ICE_TIMEOUT_SECONDS": settingInt, "WEBRTC_MAX_LATENCY_MS": settingInt,
	"INGEST_STALL_SECONDS": settingFloat, "INGEST_RESTART_MIN_MINUTES": settingFloat,
	"INGEST_RESTART_MAX_MINUTES": settingFloat, "INGEST_BACKOFF_MAX_SECONDS": settingFloat,
	"INGEST_STOP_TIMEOUT_SECONDS": settingFloat, "INGEST_IDLE_TRANSCODE_LINGER_SECONDS": settingFloat,
	"INGEST_HUB_WAIT_SECONDS": settingFloat, "INGEST_TRANSCODE_STALL_SECONDS": settingFloat,
	"INGEST_SNAPSHOT_HUB_WAIT_SECONDS": settingFloat, "INGEST_SNAPSHOT_TIMEOUT_SECONDS": settingFloat,
	"INGEST_MOTION_FIRST_FRAME_TIMEOUT_SECONDS": settingFloat, "INGEST_MOTION_STALL_SECONDS": settingFloat,
	"INGEST_MOTION_MAX_FRAME_AGE_SECONDS": settingFloat, "WEBRTC_FIRST_FRAME_TIMEOUT_SECONDS": settingFloat,
	"WEBRTC_STALL_SECONDS": settingFloat,
}

var (
	storedIntPattern   = regexp.MustCompile(`^[+-]?[0-9](?:_?[0-9])*(?:\.0+)?$`)
	storedFloatPattern = regexp.MustCompile(`(?i)^[+-]?(?:inf(?:inity)?|nan|(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:e[+-]?[0-9]+)?)$`)
)

func decodeNodeRuntimeValue(raw json.RawMessage, kind settingKind) (any, bool) {
	d := json.NewDecoder(strings.NewReader(string(raw)))
	d.UseNumber()
	var input any
	if d.Decode(&input) != nil {
		return nil, false
	}
	switch kind {
	case settingBool:
		switch v := input.(type) {
		case bool:
			return v, true
		case string:
			switch strings.ToLower(v) {
			case "1", "on", "t", "true", "y", "yes":
				return true, true
			case "0", "off", "f", "false", "n", "no":
				return false, true
			}
		case json.Number:
			f, err := v.Float64()
			if err == nil && (f == 0 || f == 1) {
				return f == 1, true
			}
		}
		return nil, false
	case settingInt, settingSecretInt:
		switch v := input.(type) {
		case bool:
			if v {
				return big.NewInt(1), true
			}
			return big.NewInt(0), true
		case json.Number:
			if strings.ContainsAny(v.String(), ".eE") {
				f, err := v.Float64()
				if err != nil || math.Trunc(f) != f || f >= -float64(math.MinInt64) || f < float64(math.MinInt64) {
					return nil, false
				}
				return big.NewInt(int64(f)), true
			}
			i, ok := new(big.Int).SetString(v.String(), 10)
			return i, ok
		case string:
			v = strings.TrimSpace(v)
			if storedIntPattern.MatchString(v) {
				whole, _, _ := strings.Cut(strings.ReplaceAll(v, "_", ""), ".")
				i, ok := new(big.Int).SetString(whole, 10)
				return i, ok
			}
		}
		return nil, false
	case settingFloat:
		switch v := input.(type) {
		case bool:
			if v {
				return float64(1), true
			}
			return float64(0), true
		case json.Number:
			f, err := v.Float64()
			return f, err == nil || errors.Is(err, strconv.ErrRange)
		case string:
			v = strings.TrimSpace(v)
			if v == "" || strings.HasPrefix(v, "_") || strings.HasSuffix(v, "_") || strings.Contains(v, "__") {
				return nil, false
			}
			v = strings.ReplaceAll(v, "_", "")
			if storedFloatPattern.MatchString(v) {
				if strings.EqualFold(strings.TrimLeft(v, "+-"), "nan") {
					return math.NaN(), true
				}
				f, err := strconv.ParseFloat(v, 64)
				return f, err == nil || errors.Is(err, strconv.ErrRange)
			}
		}
		return nil, false
	default: // Endpoint kinds in the read projection are plain strings in Settings.
		v, ok := input.(string)
		return v, ok
	}
}
