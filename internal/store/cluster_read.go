package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"math/big"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"unicode"

	"github.com/zerolink-m/zerohome-go/internal/listquery"
)

const ErrAssignmentNotFound Error = "assignment not found"

// Assignment is the public read model. It deliberately omits the lease holder,
// pending transfers, and other internal coordination fields.
type Assignment struct {
	Function    string  `json:"function"`
	ResourceID  int64   `json:"resource_id"`
	OwnerNodeID *string `json:"owner_node_id"`
	Generation  int64   `json:"generation"`
	ExpiresAt   int64   `json:"expires_at"`
	UpdatedAt   int64   `json:"updated_at"`
}

type ClusterStatus struct {
	NodeID         string              `json:"node_id"`
	ClusterEnabled bool                `json:"cluster_enabled"`
	Nodes          []ClusterNode       `json:"nodes"`
	Assignments    []ClusterAssignment `json:"assignments"`
	Unassigned     []ClusterUnassigned `json:"unassigned"`
}

type ClusterNode struct {
	NodeID       string          `json:"node_id"`
	Address      *string         `json:"address"`
	HeartbeatAge int64           `json:"heartbeat_age_seconds"`
	Alive        bool            `json:"alive"`
	Capabilities map[string]bool `json:"capabilities"`
	Version      string          `json:"version"`
}

type ClusterAssignment struct {
	Function    string  `json:"function"`
	ResourceID  int64   `json:"resource_id"`
	OwnerNodeID *string `json:"owner_node_id"`
	Generation  int64   `json:"generation"`
	ExpiresIn   int64   `json:"expires_in_seconds"`
	Expired     bool    `json:"expired"`
}

type ClusterUnassigned struct {
	Function   string `json:"function"`
	ResourceID int64  `json:"resource_id"`
	Reason     string `json:"reason"`
}

const assignmentSelect = "SELECT `function`, resource_id, owner_node_id, generation, expires_at, updated_at FROM assignments"

func scanAssignment(row interface{ Scan(...any) error }) (a Assignment, err error) {
	err = row.Scan(&a.Function, &a.ResourceID, &a.OwnerNodeID, &a.Generation, &a.ExpiresAt, &a.UpdatedAt)
	return
}

func (s Store) GetAssignment(ctx context.Context, p Principal, fn string, id int64) (Assignment, error) {
	if p.UserID <= 0 || p.Role != "admin" {
		return Assignment{}, ErrForbidden
	}
	if s.DB == nil {
		return Assignment{}, ErrNoDB
	}
	a, err := scanAssignment(s.DB.QueryRowContext(ctx, assignmentSelect+" WHERE `function` = ? AND resource_id = ?", fn, id))
	if errors.Is(err, sql.ErrNoRows) {
		return Assignment{}, ErrAssignmentNotFound
	}
	return a, err
}

func (s Store) ListAssignments(ctx context.Context, p Principal, q RuntimeQuery) ([]Assignment, int, error) {
	if p.UserID <= 0 || p.Role != "admin" {
		return nil, 0, ErrForbidden
	}
	if q.Limit < 1 || q.Limit > listquery.MaxLimit || q.Offset < 0 {
		return nil, 0, ErrInvalidPage
	}
	where, order, args, err := clusterAssignmentListSQL(q)
	if err != nil {
		return nil, 0, err
	}
	if s.DB == nil {
		return nil, 0, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, 0, err
	}
	defer tx.Rollback()
	var total int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM assignments`+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	out := []Assignment{}
	if q.Offset < total {
		out, err = readClusterAssignments(ctx, tx, where+order+` LIMIT ? OFFSET ?`, append(args, q.Limit, q.Offset)...)
		if err != nil {
			return nil, 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, 0, err
	}
	return out, total, nil
}

func clusterAssignmentListSQL(q RuntimeQuery) (where, order string, args []any, err error) {
	var conditions, ordering []string
	for _, term := range q.Search {
		if (term.Field != "function" && term.Field != "owner_node_id") || term.Value == "" {
			return "", "", nil, ErrInvalidSearch
		}
		column := "`" + term.Field + "`"
		var condition, value string
		switch term.Method {
		case "equals", "exactly":
			condition, value = column+" = ?", term.Value
		case "include", "starts", "ends", "exclude":
			condition, value = sessionLike("CAST("+column+" AS CHAR)", false, term.Method, term.Value)
		default:
			return "", "", nil, ErrInvalidSearch
		}
		conditions, args = append(conditions, condition), append(args, value)
	}
	if len(conditions) != 0 {
		where = " WHERE " + strings.Join(conditions, " AND ")
	}
	for _, term := range q.Sort {
		switch term.Field {
		case "function", "resource_id", "expires_at", "updated_at":
		default:
			return "", "", nil, ErrInvalidSort
		}
		direction := " ASC"
		if term.Desc {
			direction = " DESC"
		}
		ordering = append(ordering, "`"+term.Field+"`"+direction)
	}
	return where, " ORDER BY " + strings.Join(append(ordering, "id ASC"), ", "), args, nil
}

func readClusterAssignments(ctx context.Context, tx *sql.Tx, suffix string, args ...any) ([]Assignment, error) {
	rows, err := tx.QueryContext(ctx, assignmentSelect+suffix, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Assignment{}
	for rows.Next() {
		a, err := scanAssignment(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// ReadClusterStatus reflects persisted state; it never registers a node,
// renews a lease, or creates work. Even the camera selectors read IDs only.
func (s Store) ReadClusterStatus(ctx context.Context, p Principal, nodeID string, now int64) (ClusterStatus, error) {
	if p.UserID <= 0 || p.Role != "admin" {
		return ClusterStatus{}, ErrForbidden
	}
	if s.DB == nil {
		return ClusterStatus{}, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return ClusterStatus{}, err
	}
	defer tx.Rollback()
	enabled, aliveWithin, err := readClusterSettings(ctx, tx)
	if err != nil {
		return ClusterStatus{}, err
	}
	out := ClusterStatus{NodeID: nodeID, ClusterEnabled: enabled, Nodes: []ClusterNode{}, Assignments: []ClusterAssignment{}, Unassigned: []ClusterUnassigned{}}
	if enabled {
		out.Nodes, err = readClusterNodes(ctx, tx, now, aliveWithin)
		if err != nil {
			return ClusterStatus{}, err
		}
		assignments, err := readClusterAssignments(ctx, tx, " ORDER BY `function`, resource_id")
		if err != nil {
			return ClusterStatus{}, err
		}
		if err := populateClusterStatus(ctx, tx, &out, assignments, now); err != nil {
			return ClusterStatus{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return ClusterStatus{}, err
	}
	return out, nil
}

func readClusterSettings(ctx context.Context, tx *sql.Tx) (bool, int64, error) {
	rows, err := tx.QueryContext(ctx, globalSettingSQL+"IN ('CLUSTER_ENABLED', 'NODE_HEARTBEAT_INTERVAL_SECONDS')")
	if err != nil {
		return false, 0, err
	}
	defer rows.Close()
	enabled := false
	var intervalRaw json.RawMessage
	for rows.Next() {
		var key string
		var raw []byte
		if err := rows.Scan(&key, &raw); err != nil {
			return false, 0, err
		}
		switch key {
		case "CLUSTER_ENABLED":
			value, ok := decodeNodeRuntimeValue(raw, settingBool)
			if !ok {
				return false, 0, errInvalidGlobalSetting
			}
			enabled = value.(bool)
		case "NODE_HEARTBEAT_INTERVAL_SECONDS":
			intervalRaw = raw
		}
	}
	if err := rows.Err(); err != nil {
		return false, 0, err
	}
	var aliveWithin int64 = 20 // Twice the Python heartbeat default (10 seconds).
	if enabled && intervalRaw != nil {
		value, ok := decodeNodeRuntimeValue(intervalRaw, settingInt)
		if !ok || value.(*big.Int).Sign() <= 0 {
			return false, 0, errInvalidGlobalSetting
		}
		interval := value.(*big.Int)
		if interval.IsInt64() && interval.Int64() <= math.MaxInt64/2 {
			aliveWithin = 2 * interval.Int64()
		} else {
			aliveWithin = math.MaxInt64
		}
	}
	return enabled, aliveWithin, nil
}

func readClusterNodes(ctx context.Context, tx *sql.Tx, now, aliveWithin int64) ([]ClusterNode, error) {
	rows, err := tx.QueryContext(ctx, `SELECT node_id, address, heartbeat_at, capabilities, version FROM nodes ORDER BY node_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []ClusterNode{}
	for rows.Next() {
		var n ClusterNode
		var heartbeat int64
		var raw []byte
		if err := rows.Scan(&n.NodeID, &n.Address, &heartbeat, &raw, &n.Version); err != nil {
			return nil, err
		}
		n.HeartbeatAge = clusterSecondsBetween(now, heartbeat)
		n.Alive = n.HeartbeatAge <= aliveWithin
		if n.Address != nil && !safeClusterAddress(*n.Address) {
			n.Address = nil
		}
		n.Capabilities, err = clusterCapabilities(raw)
		if err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

func clusterCapabilities(raw []byte) (map[string]bool, error) {
	var advertised map[string]json.RawMessage
	if len(raw) != 0 && json.Unmarshal(raw, &advertised) != nil {
		return nil, Error("invalid stored cluster capabilities")
	}
	public := make(map[string]bool)
	for key, value := range advertised {
		if publicNodeCapability(key) {
			switch string(value) {
			case "true":
				public[key] = true
			case "false":
				public[key] = false
			}
		}
	}
	return public, nil
}

func safeClusterAddress(address string) bool {
	// The address is an identifier for the node, not an arbitrary URL. Accept
	// bare addresses and credential-free HTTP(S) origins, not paths or options.
	if strings.HasPrefix(address, "http://") || strings.HasPrefix(address, "https://") {
		return safeSettingEndpoint(settingHTTP, address)
	}
	if address == "" {
		return true
	}
	if strings.ContainsAny(address, "@/?#%\\") || strings.ContainsFunc(address, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) {
		return false
	}
	if _, err := netip.ParseAddr(strings.TrimSuffix(strings.TrimPrefix(address, "["), "]")); err == nil {
		return true
	}
	host := address
	if strings.ContainsRune(address, ':') {
		var port string
		var err error
		host, port, err = net.SplitHostPort(address)
		if err != nil {
			return false
		}
		if _, err := strconv.ParseUint(port, 10, 16); err != nil {
			return false
		}
		if _, err := netip.ParseAddr(host); err == nil {
			return true
		}
	}
	return host != "" && !strings.ContainsFunc(host, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '.' && r != '-' && r != '_'
	})
}

// Difference in seconds, clamped to the response counter's range.
func clusterSecondsBetween(later, earlier int64) int64 {
	if later <= earlier {
		return 0
	}
	if earlier < 0 && later > math.MaxInt64+earlier {
		return math.MaxInt64
	}
	return later - earlier
}

const clusterIngestIDs = `SELECT id FROM cams WHERE enabled = 1 AND connection_resource_id IS NULL
	AND LENGTH(address) > 0 ORDER BY id`

// Equivalent to motion_lifecycle.select_cams and eligible_preferences. Accepted
// invitations are matched by email (not recipient_id), as in the worker.
const clusterMotionIDs = `SELECT c.id FROM cams AS c JOIN users AS o ON o.id = c.owner
	WHERE c.enabled = 1 AND c.connection_resource_id IS NULL AND c.motion_paused IS FALSE
	AND o.motion_detection_allowed = 1 AND EXISTS (
		SELECT 1 FROM push_settings AS p JOIN users AS u ON u.id = p.user_id
		WHERE p.device_type = 'cams' AND p.device_id = c.id AND p.motion_detection_enabled = 1
		AND (u.id = c.owner OR u.role = 'admin' OR EXISTS (
			SELECT 1 FROM invitations AS i WHERE i.device_type = 'cams' AND i.device_id = c.id
			AND i.status = 'accepted' AND CAST(LOWER(i.email) AS BINARY) = CAST(LOWER(u.email) AS BINARY)
		))
	) ORDER BY c.id`

type clusterFunctionResource struct {
	function string
	resource int64
}

type clusterFunctionOwner struct {
	function string
	owner    string
}

func populateClusterStatus(ctx context.Context, tx *sql.Tx, out *ClusterStatus, rows []Assignment, now int64) error {
	live := make(map[clusterFunctionResource]bool)
	loads := make(map[clusterFunctionOwner]int64)
	for _, a := range rows {
		expiresIn := clusterSecondsBetween(a.ExpiresAt, now)
		expired := a.OwnerNodeID == nil || expiresIn == 0
		out.Assignments = append(out.Assignments, ClusterAssignment{
			Function: a.Function, ResourceID: a.ResourceID, OwnerNodeID: a.OwnerNodeID, Generation: a.Generation,
			ExpiresIn: expiresIn, Expired: expired,
		})
		if !expired {
			live[clusterFunctionResource{a.Function, a.ResourceID}] = true
			loads[clusterFunctionOwner{a.Function, *a.OwnerNodeID}]++
		}
	}
	for _, fn := range []struct{ name, selector string }{
		{"ingest", clusterIngestIDs}, {"motion", clusterMotionIDs}, {"healthcheck", ""},
		{"switch_sync", ""}, {"connection_sync", ""}, {"tuya_events", ""},
	} {
		var capable []string
		for _, n := range out.Nodes {
			if n.Alive && n.Capabilities[fn.name] {
				capable = append(capable, n.NodeID)
			}
		}
		if fn.selector == "" && len(capable) == 0 {
			continue // a global function disabled on every alive node isn't wanted
		}
		ids := []int64{0} // globals use a single resource, id 0
		if fn.selector != "" {
			var err error
			ids, err = readClusterWanted(ctx, tx, fn.selector)
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				// As in Python, a failed selector does not hide the rest of the
				// snapshot. Avoid logging database error text or row values.
				slog.Warn("cluster status selector failed", "function", fn.name)
				continue
			}
		}
		reason := "unowned"
		if len(capable) == 0 {
			reason = "no_capable_node"
		} else if fn.selector != "" {
			exhausted, err := clusterCapacityExhausted(ctx, tx, fn.name, capable, loads)
			if err != nil {
				return err
			}
			if exhausted {
				reason = "capacity_exhausted"
			}
		}
		for _, id := range ids {
			if !live[clusterFunctionResource{fn.name, id}] {
				out.Unassigned = append(out.Unassigned, ClusterUnassigned{fn.name, id, reason})
			}
		}
	}
	return nil
}

func readClusterWanted(ctx context.Context, tx *sql.Tx, query string) ([]int64, error) {
	rows, err := tx.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func clusterCapacityExhausted(ctx context.Context, tx *sql.Tx, fn string, capable []string, loads map[clusterFunctionOwner]int64) (bool, error) {
	args := make([]any, 1, len(capable)+1)
	args[0] = fn
	for _, id := range capable {
		args = append(args, id)
	}
	rows, err := tx.QueryContext(ctx, `SELECT node_id, capacity FROM node_capabilities WHERE capability = ? AND node_id IN (?`+
		strings.Repeat(", ?", len(capable)-1)+`)`, args...)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	exhausted := make(map[string]bool)
	for rows.Next() {
		var id string
		var limit sql.NullInt64
		if err := rows.Scan(&id, &limit); err != nil {
			return false, err
		}
		exhausted[id] = limit.Valid && loads[clusterFunctionOwner{fn, id}] >= limit.Int64
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	for _, id := range capable {
		if !exhausted[id] { // null or missing capacity is unlimited
			return false, nil
		}
	}
	return true, nil
}
