package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"

	"github.com/go-sql-driver/mysql"
	"github.com/zerolink-m/zerohome-go/internal/cluster/schedule"
)

const ErrInvalidCameraHandoff Error = "invalid camera handoff"

// CameraHandoff is a committed reservation against a specific donor lease.
// It does not grant ownership to the receiver or release the donor.
// ExpiresAt is the reservation deadline, distinct from Source.ExpiresAt.
type CameraHandoff struct {
	Source         ClusterLease
	ReceiverNodeID string
	ExpiresAt      int64
}

func cameraHandoffFunction(function string) bool { return function == "ingest" || function == "motion" }

// ReserveCameraHandoff runs only the reservation part of rebalance.py. Wanted
// must be the authoritative camera selection for this function. Unowned work
// is not treated as acquired: the planner gets no Missing candidates, and no
// claims or outgoing decisions are applied. Durations are whole seconds.
// A nil result means no reservation was made. This uses the seeded per-function
// locks and transfer columns from Python migration 48800_cluster_rebalance.
func (s ClusterLeaseDBClock) ReserveCameraHandoff(ctx context.Context, function string, wanted []int64, receiver string, ttl, renewInterval, heartbeatInterval int64) (*CameraHandoff, error) {
	if !cameraHandoffFunction(function) || !validClusterLeaseString(receiver, 64) || ttl <= 0 ||
		renewInterval <= 0 || renewInterval > math.MaxInt64/3 || heartbeatInterval <= 0 || heartbeatInterval > math.MaxInt64/2 {
		return nil, ErrInvalidCameraHandoff
	}
	for _, id := range wanted {
		if id <= 0 || id > math.MaxInt32 {
			return nil, ErrInvalidCameraHandoff
		}
	}
	if s.Store.DB == nil {
		return nil, ErrNoDB
	}
	var err error
	for attempt := 0; attempt < clusterLeaseAttempts; attempt++ {
		var handoff *CameraHandoff
		handoff, err = s.reserveCameraHandoff(ctx, function, wanted, receiver, max(ttl, 3*renewInterval), renewInterval, heartbeatInterval)
		if err == nil {
			return handoff, nil
		}
		var dbErr *mysql.MySQLError
		if ctx.Err() != nil || !errors.As(err, &dbErr) || dbErr.Number != 1213 {
			break
		}
	}
	return nil, fmt.Errorf("reserve camera handoff: %w", err)
}

func (s ClusterLeaseDBClock) reserveCameraHandoff(ctx context.Context, function string, wanted []int64, receiver string, transferTTL, renewInterval, heartbeatInterval int64) (*CameraHandoff, error) {
	tx, err := s.Store.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	// This takes the same exclusive row lock as the Python sequence UPDATE.
	// Never proceed without it, including on an incompletely migrated schema.
	var locked string
	if err := tx.QueryRowContext(ctx, "SELECT `function` FROM camera_assignment_locks WHERE `function` = ? FOR UPDATE", function).Scan(&locked); err != nil {
		return nil, fmt.Errorf("lock camera assignments: %w", err)
	}
	if locked != function {
		return nil, ErrInvalidCameraHandoff
	}
	rows, assignments, err := lockCameraHandoffAssignments(ctx, tx, function)
	if err != nil {
		return nil, err
	}
	peers, err := readCameraHandoffPeers(ctx, tx, function)
	if err != nil {
		return nil, err
	}
	// A lock wait must not extend the apparent lifetime of a donor or transfer.
	now, err := readClusterLeaseDBTime(ctx, tx)
	if err != nil {
		return nil, err
	}
	if !validClusterLeaseTTL(transferTTL, now) {
		return nil, ErrInvalidCameraHandoff
	}
	plan := schedule.PlanCamera(schedule.Selection{Function: function, Wanted: wanted}, schedule.CameraSnapshot{
		NodeID: receiver, Now: now, RenewInterval: renewInterval, HeartbeatInterval: heartbeatInterval,
		Peers: peers, Assignments: assignments,
	})
	if plan.Request == nil {
		return nil, nil
	}
	id := *plan.Request
	row := rows[id]
	source := ClusterLease{Function: function, ResourceID: id, OwnerNodeID: row.owner.String,
		Holder: row.holder.String, Generation: row.generation, ExpiresAt: row.expiresAt}
	if !validClusterLeaseToken(source) {
		return nil, ErrInvalidClusterLease
	}
	handoff := CameraHandoff{Source: source, ReceiverNodeID: receiver, ExpiresAt: now + transferTTL}
	if _, err := tx.ExecContext(ctx, `UPDATE assignments SET transfer_node_id = ?, transfer_expires_at = ? WHERE id = ?`,
		receiver, handoff.ExpiresAt, row.id); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &handoff, nil
}

func lockCameraHandoffAssignments(ctx context.Context, tx *sql.Tx, function string) (map[int64]clusterLeaseRow, map[int64]schedule.Assignment, error) {
	rows, err := tx.QueryContext(ctx, "SELECT resource_id, id, `function`, owner_node_id, generation, expires_at, holder, transfer_node_id, transfer_expires_at"+
		" FROM assignments WHERE `function` = ? ORDER BY resource_id FOR UPDATE", function)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	leases := make(map[int64]clusterLeaseRow)
	assignments := make(map[int64]schedule.Assignment)
	for rows.Next() {
		var id int64
		var r clusterLeaseRow
		if err := rows.Scan(&id, &r.id, &r.function, &r.owner, &r.generation, &r.expiresAt, &r.holder, &r.recipient, &r.transferExpiresAt); err != nil {
			return nil, nil, err
		}
		if r.function != function {
			// An alias under the DB collation is not a lease for this function.
			continue
		}
		leases[id] = r
		a := schedule.Assignment{Owner: r.owner.String, Receiver: r.recipient.String,
			ExpiresAt: r.expiresAt, TransferExpiresAt: r.transferExpiresAt.Int64}
		if r.holder.Valid {
			a.Holder = &r.holder.String
		}
		assignments[id] = a
	}
	return leases, assignments, rows.Err()
}

func readCameraHandoffPeers(ctx context.Context, tx *sql.Tx, function string) (map[string]schedule.Peer, error) {
	rows, err := tx.QueryContext(ctx, `SELECT n.node_id, n.started_at, n.heartbeat_at, n.capabilities, c.node_id, c.capability, c.capacity
	FROM nodes AS n LEFT JOIN node_capabilities AS c ON c.node_id = n.node_id AND c.capability = ?`, function)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	peers := make(map[string]schedule.Peer)
	for rows.Next() {
		var id string
		var raw []byte
		var capNode, capFunction sql.NullString
		var capacity sql.NullInt64
		var peer schedule.Peer
		if err := rows.Scan(&id, &peer.StartedAt, &peer.Heartbeat, &raw, &capNode, &capFunction, &capacity); err != nil {
			return nil, err
		}
		capabilities, err := clusterCapabilities(raw)
		if err != nil {
			return nil, err
		}
		peer.Enabled = capabilities[function]
		if capacity.Valid && capNode.String == id && capFunction.String == function {
			peer.Capacity = &capacity.Int64
		}
		peers[id] = peer
	}
	return peers, rows.Err()
}

// ValidateCameraHandoff checks a reservation and its donor lease at the DB
// clock under the assignment lock. Renewal of the same donor is allowed; a
// release, takeover, or expired/changed reservation invalidates the token.
// This is a point-in-time fence, not authority to start work on the receiver
// or a fresh validation of the receiver's placement policy.
func (s ClusterLeaseDBClock) ValidateCameraHandoff(ctx context.Context, handoff CameraHandoff) (bool, error) {
	return s.checkCameraHandoff(ctx, handoff, 0, false)
}

// CheckCameraDrain additionally requires a fresh, enabled receiver with room.
func (s ClusterLeaseDBClock) CheckCameraDrain(ctx context.Context, handoff CameraHandoff, heartbeat int64) (bool, error) {
	if heartbeat <= 0 || heartbeat > math.MaxInt64/2 {
		return false, ErrInvalidCameraHandoff
	}
	return s.checkCameraHandoff(ctx, handoff, heartbeat, false)
}

// ReleaseCameraHandoff repeats the drain fence under the same lock as release.
// Call only after local stop confirmation. Never fall back to ordinary release.
func (s ClusterLeaseDBClock) ReleaseCameraHandoff(ctx context.Context, handoff CameraHandoff, heartbeat int64) (bool, error) {
	if heartbeat <= 0 || heartbeat > math.MaxInt64/2 {
		return false, ErrInvalidCameraHandoff
	}
	return s.checkCameraHandoff(ctx, handoff, heartbeat, true)
}

func (s ClusterLeaseDBClock) checkCameraHandoff(ctx context.Context, handoff CameraHandoff, heartbeat int64, release bool) (bool, error) {
	source := handoff.Source
	if !cameraHandoffFunction(source.Function) || source.ResourceID <= 0 || !validClusterLeaseToken(source) ||
		!validClusterLeaseString(handoff.ReceiverNodeID, 64) || source.OwnerNodeID == handoff.ReceiverNodeID || handoff.ExpiresAt <= 0 {
		return false, ErrInvalidCameraHandoff
	}
	return s.Store.mutateClusterLease(ctx, "validate handoff for", source.Function, source.ResourceID, func(tx *sql.Tx, row *clusterLeaseRow) (bool, error) {
		if !row.matches(source) || !row.recipient.Valid || row.recipient.String != handoff.ReceiverNodeID ||
			!row.transferExpiresAt.Valid || row.transferExpiresAt.Int64 != handoff.ExpiresAt {
			return false, nil
		}
		now, ready, err := cameraReceiverTime(ctx, tx, source.Function, handoff.ReceiverNodeID, heartbeat)
		if err != nil || !ready || row.expiresAt <= now || handoff.ExpiresAt <= now {
			return false, err
		}
		if release {
			_, err = tx.ExecContext(ctx, clearClusterLease+`, updated_at = ? WHERE id = ?`, now, row.id)
		}
		return true, err
	})
}

// OutgoingCameraHandoffs returns hints only. The runtime must match the local
// worker token and CheckCameraDrain before acting on a candidate.
func (s ClusterLeaseDBClock) OutgoingCameraHandoffs(ctx context.Context, function, donor string) ([]CameraHandoff, error) {
	if !cameraHandoffFunction(function) || !validClusterLeaseString(donor, 64) {
		return nil, ErrInvalidCameraHandoff
	}
	if s.Store.DB == nil {
		return nil, ErrNoDB
	}
	rows, err := s.Store.DB.QueryContext(ctx, "SELECT `function`, resource_id, owner_node_id, holder, generation, expires_at, transfer_node_id, transfer_expires_at FROM assignments WHERE `function` = ? AND owner_node_id = ?"+
		` AND holder IS NOT NULL AND transfer_node_id IS NOT NULL AND transfer_expires_at > UNIX_TIMESTAMP() AND expires_at > UNIX_TIMESTAMP() ORDER BY resource_id`, function, donor)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []CameraHandoff
	for rows.Next() {
		var h CameraHandoff
		l := &h.Source
		if err := rows.Scan(&l.Function, &l.ResourceID, &l.OwnerNodeID, &l.Holder, &l.Generation, &l.ExpiresAt, &h.ReceiverNodeID, &h.ExpiresAt); err != nil {
			return nil, err
		}
		if l.Function == function && l.OwnerNodeID == donor {
			result = append(result, h)
		}
	}
	return result, rows.Err()
}

// TryAcquireCameraLease keeps ordinary lease arbitration, but checks the
// receiver again when consuming a reservation, even after donor release.
func (s ClusterLeaseDBClock) TryAcquireCameraLease(ctx context.Context, function string, id int64, node, holder string, ttl, heartbeat int64) (*ClusterLease, error) {
	if !cameraHandoffFunction(function) || id <= 0 || heartbeat <= 0 || heartbeat > math.MaxInt64/2 {
		return nil, ErrInvalidCameraHandoff
	}
	return s.Store.tryAcquireClusterLease(ctx, function, id, node, holder, ttl, readClusterLeaseDBTime, heartbeat, false)
}

// Sample the assignment and receiver fences at one DB time, after lock waits.
// A zero heartbeat is only used for the original token-only validation.
func cameraReceiverTime(ctx context.Context, tx *sql.Tx, function, receiver string, heartbeat int64) (int64, bool, error) {
	if heartbeat == 0 {
		now, err := readClusterLeaseDBTime(ctx, tx)
		return now, err == nil, err
	}
	var node string
	var started, seen int64
	var raw []byte
	var capNode, capability sql.NullString
	var capacity sql.NullInt64
	err := tx.QueryRowContext(ctx, `SELECT n.node_id, n.started_at, n.heartbeat_at, n.capabilities, c.node_id, c.capability, c.capacity
		FROM nodes AS n LEFT JOIN node_capabilities AS c ON c.node_id = n.node_id AND c.capability = ?
		WHERE n.node_id = ? FOR UPDATE`, function, receiver).Scan(&node, &started, &seen, &raw, &capNode, &capability, &capacity)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	caps, err := clusterCapabilities(raw)
	if err != nil || node != receiver || !caps[function] || seen <= started ||
		(capNode.Valid && (capNode.String != receiver || capability.String != function)) {
		return 0, false, err
	}
	if capacity.Valid {
		var used int64
		err = tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM assignments WHERE `function` = ? AND owner_node_id = ? AND expires_at > UNIX_TIMESTAMP()", function, receiver).Scan(&used)
		if err != nil || used >= capacity.Int64 {
			return 0, false, err
		}
	}
	now, err := readClusterLeaseDBTime(ctx, tx)
	return now, err == nil && seen >= now-2*heartbeat && started <= now-heartbeat, err
}

// ClusterNodeLeases additionally fences ordinary camera claims on a fresh
// heartbeat, advertised capability and available capacity. Like reservation
// consumption this requires at least one heartbeat after registration.
type ClusterNodeLeases struct{ ClusterLeaseDBClock }

func (s ClusterNodeLeases) TryAcquireCameraLease(ctx context.Context, function string, id int64, node, holder string, ttl, heartbeat int64) (*ClusterLease, error) {
	if !cameraHandoffFunction(function) || id <= 0 || heartbeat <= 0 || heartbeat > math.MaxInt64/2 {
		return nil, ErrInvalidCameraHandoff
	}
	return s.Store.tryAcquireClusterLease(ctx, function, id, node, holder, ttl, readClusterLeaseDBTime, heartbeat, true)
}
