package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"unicode"

	"github.com/go-sql-driver/mysql"
	"github.com/zerolink-m/zerohome-go/internal/cluster/identity"
)

const (
	ErrInvalidClusterNode    Error = "invalid cluster node input"
	ErrClusterNodeMissing    Error = "cluster node registration is missing"
	ErrClusterNodeIdentity   Error = "cluster node identity does not match registration"
	ErrClusterNodeStale      Error = "cluster node write is stale"
	clusterNodeWriteAttempts       = 5
)

// ClusterNodeAdvertisement contains only the effective capabilities, public
// address, and build version supplied by the caller, not raw runtime settings.
type ClusterNodeAdvertisement struct {
	Capabilities map[string]bool
	Address      string
	Version      string
}

// RegisterClusterNode records a process start at now (Unix seconds). Only a
// pending identity may insert a missing row. Existing legacy rows without an
// identity marker can be bound here; an existing marker must match exactly.
// The identity must come from the caller's trusted local record. The caller
// may mark that record registered only after this succeeds.
func (s Store) RegisterClusterNode(ctx context.Context, local identity.Identity, advertised ClusterNodeAdvertisement, now int64) error {
	return s.writeClusterNode(ctx, local, advertised, nil, now)
}

// HeartbeatClusterNode refreshes an existing registration without changing its
// start time. startedAt must be the Unix second of this process's registration.
// This fence rejects heartbeats from earlier starts, not starts in the same
// second. It is not a process token and does not confer lease ownership.
func (s Store) HeartbeatClusterNode(ctx context.Context, local identity.Identity, advertised ClusterNodeAdvertisement, startedAt, now int64) error {
	return s.writeClusterNode(ctx, local, advertised, &startedAt, now)
}

const lockClusterNode = `SELECT node_id, started_at, heartbeat_at, JSON_TYPE(configuration),
 JSON_EXTRACT(configuration, '$.identity_id') FROM nodes WHERE node_id = ? FOR UPDATE`

var clusterNodeVersion = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._+\-]{0,63}$`)

func (s Store) writeClusterNode(ctx context.Context, local identity.Identity, advertised ClusterNodeAdvertisement, startedAt *int64, now int64) error {
	if !validClusterLeaseString(local.NodeID, 64) || strings.TrimSpace(local.NodeID) != local.NodeID ||
		strings.ContainsFunc(local.NodeID, unicode.IsControl) ||
		now < 0 || (startedAt != nil && (local.Pending || *startedAt < 0 || *startedAt > now)) ||
		!clusterNodeVersion.MatchString(advertised.Version) {
		return ErrInvalidClusterNode
	}
	var address any
	if addr := strings.TrimSpace(advertised.Address); addr != "" {
		if !validClusterLeaseString(addr, 255) || !safeClusterAddress(addr) {
			return ErrInvalidClusterNode
		}
		address = addr
	}
	caps := advertised.Capabilities
	if caps == nil {
		caps = map[string]bool{}
	}
	for key := range caps {
		if !publicNodeCapability(key) {
			return ErrInvalidClusterNode
		}
	}
	// Encoding a map with string keys and boolean values cannot fail.
	rawCaps, _ := json.Marshal(caps)
	if s.DB == nil {
		return ErrNoDB
	}

	var err error
	for attempt := 0; attempt < clusterNodeWriteAttempts; attempt++ {
		err = s.clusterNodeTransaction(ctx, local, string(rawCaps), address, advertised.Version, startedAt, now)
		var dbErr *mysql.MySQLError
		if ctx.Err() != nil || !errors.As(err, &dbErr) || (dbErr.Number != 1213 && dbErr.Number != 1062) {
			break
		}
	}
	if err != nil {
		return fmt.Errorf("persist cluster node: %w", err)
	}
	return nil
}

// The lock makes the identity and timestamp checks atomic with the update.
// READ COMMITTED leaves missing-row inserts to race on the primary key; the
// loser retries and verifies the winner's row, including exact ID spelling.
func (s Store) clusterNodeTransaction(ctx context.Context, local identity.Identity, caps string, address any, version string, startedAt *int64, now int64) error {
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var storedID, configType string
	var storedStart, heartbeat int64
	var marker []byte
	err = tx.QueryRowContext(ctx, lockClusterNode, local.NodeID).Scan(&storedID, &storedStart, &heartbeat, &configType, &marker)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		if startedAt != nil || !local.Pending {
			return ErrClusterNodeMissing
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO nodes (node_id, started_at, heartbeat_at, capabilities, configuration, address, version)
 VALUES (?, ?, ?, ?, JSON_OBJECT('identity_id', ?), ?, ?)`, local.NodeID, now, now, caps, local.NodeID, address, version)
	case err != nil:
		return err
	default:
		var recorded *string
		if storedID != local.NodeID || (configType != "OBJECT" && configType != "NULL") ||
			(len(marker) != 0 && json.Unmarshal(marker, &recorded) != nil) ||
			(recorded != nil && *recorded != "" && *recorded != local.NodeID) {
			return ErrClusterNodeIdentity
		}
		bound := recorded != nil && *recorded == local.NodeID
		if startedAt != nil && !bound {
			return ErrClusterNodeIdentity
		}
		if now < heartbeat || now < storedStart || (startedAt != nil && *startedAt != storedStart) {
			return ErrClusterNodeStale
		}
		switch {
		case startedAt != nil:
			_, err = tx.ExecContext(ctx, `UPDATE nodes SET heartbeat_at = ?, capabilities = ?, address = ?, version = ? WHERE node_id = ?`,
				now, caps, address, version, storedID)
		case bound:
			_, err = tx.ExecContext(ctx, `UPDATE nodes SET started_at = ?, heartbeat_at = ?, capabilities = ?, address = ?, version = ? WHERE node_id = ?`,
				now, now, caps, address, version, storedID)
		default:
			_, err = tx.ExecContext(ctx, `UPDATE nodes SET started_at = ?, heartbeat_at = ?, capabilities = ?, address = ?, version = ?,
 configuration = JSON_SET(IF(JSON_TYPE(configuration) = 'NULL', JSON_OBJECT(), configuration), '$.identity_id', ?) WHERE node_id = ?`,
				now, now, caps, address, version, storedID, storedID)
		}
	}
	if err != nil {
		return err
	}
	// A locked, matched row can be unchanged on a same-second repeat. Do not
	// use RowsAffected to decide success or missingness.
	return tx.Commit()
}
