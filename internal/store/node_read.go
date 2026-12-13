package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
)

// NodeConfiguration reports persisted node configuration, not lease ownership
// or the native configuration JSON stored in the nodes table.
type NodeConfiguration struct {
	ID           string                     `json:"node_id"`
	Address      *string                    `json:"address"`
	StartedAt    int64                      `json:"started_at"`
	HeartbeatAt  int64                      `json:"heartbeat_at"`
	Version      string                     `json:"version"`
	Settings     map[string]json.RawMessage `json:"settings"`
	Capabilities map[string]NodeCapability  `json:"capabilities"`
}

type NodeCapability struct {
	Supported bool   `json:"supported"`
	Enabled   bool   `json:"enabled"`
	Capacity  *int64 `json:"capacity"`
}

const ErrNodeNotFound Error = "node not found"

const nodeColumns = `node_id, address, started_at, heartbeat_at, version`

func (s Store) ReadNodeConfiguration(ctx context.Context, p Principal, id string) (NodeConfiguration, int64, error) {
	var node NodeConfiguration
	if p.Role != "admin" || p.UserID <= 0 {
		return node, 0, ErrForbidden
	}
	if s.DB == nil {
		return node, 0, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return node, 0, err
	}
	defer tx.Rollback()
	if err := scanNode(tx.QueryRowContext(ctx, `SELECT `+nodeColumns+` FROM nodes WHERE node_id = ?`, id), &node); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return node, 0, ErrNodeNotFound
		}
		return node, 0, err
	}
	out := []NodeConfiguration{node}
	if err := fillNodeDetails(ctx, tx, out); err != nil {
		return node, 0, err
	}
	var revision int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE((SELECT revision FROM system_settings WHERE id = 1),0)`).Scan(&revision); err != nil {
		return node, 0, err
	}
	if err := tx.Commit(); err != nil {
		return node, 0, err
	}
	return out[0], revision, nil
}

func (s Store) ListNodeConfigurations(ctx context.Context, p Principal, q RuntimeQuery) ([]NodeConfiguration, int, error) {
	if p.Role != "admin" || p.UserID <= 0 {
		return nil, 0, ErrForbidden
	}
	if s.DB == nil {
		return nil, 0, ErrNoDB
	}
	if q.Limit < 1 || q.Limit > 255 || q.Offset < 0 {
		return nil, 0, ErrInvalidPage
	}
	where, order, args, err := nodeQuerySQL(q)
	if err != nil {
		return nil, 0, err
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, 0, err
	}
	defer tx.Rollback()
	var total int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM nodes`+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	out := make([]NodeConfiguration, 0)
	if q.Offset < total {
		rows, err := tx.QueryContext(ctx, `SELECT `+nodeColumns+` FROM nodes`+where+order+` LIMIT ? OFFSET ?`, append(args, q.Limit, q.Offset)...)
		if err != nil {
			return nil, 0, err
		}
		for rows.Next() {
			var node NodeConfiguration
			if err := scanNode(rows, &node); err != nil {
				rows.Close()
				return nil, 0, err
			}
			out = append(out, node)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, 0, err
		}
		if err := fillNodeDetails(ctx, tx, out); err != nil {
			return nil, 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, 0, err
	}
	return out, total, nil
}

func nodeQuerySQL(q RuntimeQuery) (string, string, []any, error) {
	var preds, orders []string
	var args []any
	for _, term := range q.Search {
		switch term.Field {
		case "node_id", "address", "version":
		default:
			return "", "", nil, ErrInvalidSearch
		}
		var cond string
		var value any
		switch term.Method {
		case "equals", "exactly":
			cond, value = term.Field+" = ?", term.Value
		case "include", "exclude", "starts", "ends":
			cond, value = sessionLike(term.Field, false, term.Method, term.Value)
		default:
			return "", "", nil, ErrInvalidSearch
		}
		preds, args = append(preds, cond), append(args, value)
	}
	for _, term := range q.Sort {
		switch term.Field {
		case "node_id", "heartbeat_at", "version":
		default:
			return "", "", nil, ErrInvalidSort
		}
		suffix := " ASC"
		if term.Desc {
			suffix = " DESC"
		}
		orders = append(orders, term.Field+suffix)
	}
	where, order := "", ""
	if len(preds) > 0 {
		where = " WHERE " + strings.Join(preds, " AND ")
	}
	if len(orders) > 0 {
		order = " ORDER BY " + strings.Join(orders, ", ")
	}
	return where, order, args, nil
}

func scanNode(row interface{ Scan(...any) error }, node *NodeConfiguration) error {
	return row.Scan(&node.ID, &node.Address, &node.StartedAt, &node.HeartbeatAt, &node.Version)
}

func fillNodeDetails(ctx context.Context, tx *sql.Tx, nodes []NodeConfiguration) error {
	if len(nodes) == 0 {
		return nil
	}
	args := make([]any, 0, len(nodes))
	byID := make(map[string]*NodeConfiguration, len(nodes))
	for i := range nodes {
		n := &nodes[i]
		n.Settings = make(map[string]json.RawMessage)
		n.Capabilities = make(map[string]NodeCapability)
		byID[n.ID] = n
		args = append(args, n.ID)
	}
	in := ` WHERE node_id IN (` + strings.Repeat("?,", len(args)-1) + `?)`
	rows, err := tx.QueryContext(ctx, "SELECT node_id, `key`, value FROM node_settings"+in, args...)
	if err != nil {
		return err
	}
	for rows.Next() {
		var id, key string
		var v json.RawMessage
		if err := rows.Scan(&id, &key, &v); err != nil {
			rows.Close()
			return err
		}
		if n := byID[id]; n != nil && publicNodeSetting(key, v) {
			n.Settings[key] = v
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	rows, err = tx.QueryContext(ctx, `SELECT node_id, capability, supported, enabled, capacity FROM node_capabilities`+in, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, capability string
		var value NodeCapability
		if err := rows.Scan(&id, &capability, &value.Supported, &value.Enabled, &value.Capacity); err != nil {
			return err
		}
		if n := byID[id]; n != nil && publicNodeCapability(capability) {
			n.Capabilities[capability] = value
		}
	}
	return rows.Err()
}

// Keep the public view bounded to the baseline node fields, even if an
// unrecognized or secret key has been written directly into node_settings.
func publicNodeSetting(key string, raw json.RawMessage) bool {
	switch key {
	case "NODE_ADDRESS", "CACHE_DIR", "MOTION_FILES_DIR", "HLS_TEMP_DIR", "INGEST_REGISTRY_DIR", "CLUSTER_MEDIA_HOST", "WEBRTC_PUBLIC_IP", "FFMPEG_BINARY", "FFPROBE_BINARY":
		var v *string
		return json.Unmarshal(raw, &v) == nil
	case "CLUSTER_MEDIA_PORT", "WEBRTC_UDP_PORT_MIN", "WEBRTC_UDP_PORT_MAX", "INGEST_MAX_BUFFER_BYTES", "INGEST_SNAPSHOT_MAX_PARALLEL", "INGEST_STALL_SECONDS", "INGEST_RESTART_MIN_MINUTES", "INGEST_RESTART_MAX_MINUTES", "INGEST_BACKOFF_MAX_SECONDS", "INGEST_STOP_TIMEOUT_SECONDS", "INGEST_IDLE_TRANSCODE_LINGER_SECONDS", "INGEST_HUB_WAIT_SECONDS", "INGEST_TRANSCODE_STALL_SECONDS", "INGEST_SNAPSHOT_HUB_WAIT_SECONDS", "INGEST_SNAPSHOT_TIMEOUT_SECONDS", "INGEST_MOTION_FIRST_FRAME_TIMEOUT_SECONDS", "INGEST_MOTION_STALL_SECONDS", "INGEST_MOTION_MAX_FRAME_AGE_SECONDS", "INGEST_MOTION_RESTART_ATTEMPTS", "WEBRTC_MAX_BITRATE", "WEBRTC_ICE_TIMEOUT_SECONDS", "WEBRTC_FIRST_FRAME_TIMEOUT_SECONDS", "WEBRTC_STALL_SECONDS", "WEBRTC_MAX_LATENCY_MS":
		var v *float64
		return json.Unmarshal(raw, &v) == nil
	default:
		return false
	}
}

func publicNodeCapability(key string) bool {
	switch key {
	case "ingest", "motion", "healthcheck", "tuya_events", "connection_sync", "switch_sync", "notify", "motion_cleanup", "session_cleanup", "hls", "webrtc":
		return true
	default:
		return false
	}
}
