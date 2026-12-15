package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"unicode/utf8"

	"github.com/go-sql-driver/mysql"
)

// ClusterLease is a process-scoped ownership token, not a public status model.
// ExpiresAt is the expiration returned by acquisition or renewal (Unix seconds),
// not a write fence: it can change without changing ownership or generation.
type ClusterLease struct {
	Function    string
	ResourceID  int64
	OwnerNodeID string
	Generation  int64
	ExpiresAt   int64
	Holder      string
}

const ErrInvalidClusterLease Error = "invalid cluster lease"

const clusterLeaseAttempts = 5

// ClusterLeaseDBClock is the live MySQL lease repository. Unlike the pinned
// caller-timed Store methods, it samples the database clock under the row lock.
// Use it for runtime ownership; its expirations are Unix seconds from MySQL.
type ClusterLeaseDBClock struct{ Store Store }

// PublishIngest holds the exact assignment lock only around a completed
// recording's final no-replace link. Never run a remux or retry publication
// here. The SQL lock serializes cooperating ownership changes, not wall time:
// expiry, cancellation or connection loss can race the syscall. SQL and the
// filesystem are not one transaction. A successful link survives rollback;
// never attempt to undo it by deleting a pathname.
func (s Store) PublishIngest(ctx context.Context, lease ClusterLease, link func() error) error {
	return s.PublishIngestChecked(ctx, lease, nil, link)
}

// IngestCheck may lock additional authorization rows for the final link.
// It must not end the transaction or make changes.
type IngestCheck func(context.Context, *sql.Tx, ClusterLease) error

// PublishIngestChecked runs check under the assignment lock, before sampling
// expiry so time spent waiting for authorization locks counts against the lease.
func (s Store) PublishIngestChecked(ctx context.Context, lease ClusterLease, check IngestCheck, link func() error) error {
	if lease.Function != "ingest" || lease.ResourceID <= 0 || !validClusterLeaseToken(lease) || link == nil {
		return ErrInvalidClusterLease
	}
	if s.DB == nil {
		return ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback() // Lock only; no SQL writes to commit.
	row, err := lockClusterLeaseRow(ctx, tx, lease.Function, lease.ResourceID)
	if err != nil {
		return err
	}
	if !row.matches(lease) {
		return ErrInvalidClusterLease
	}
	if check != nil {
		if err := check(ctx, tx, lease); err != nil {
			return err
		}
	}
	now, err := readClusterLeaseDBTime(ctx, tx)
	if err != nil {
		return err
	}
	if row.expiresAt <= now {
		return ErrInvalidClusterLease
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return link()
}

type clusterLeaseClock func(context.Context, *sql.Tx) (int64, error)

func fixedClusterLeaseTime(now int64) clusterLeaseClock {
	return func(context.Context, *sql.Tx) (int64, error) { return now, nil }
}

func readClusterLeaseDBTime(ctx context.Context, tx *sql.Tx) (int64, error) {
	// Use a separate statement: MySQL's statement clock in SELECT FOR UPDATE
	// would reflect the start of the statement, before any wait for the lock.
	var now int64
	err := tx.QueryRowContext(ctx, "SELECT UNIX_TIMESTAMP()").Scan(&now)
	return now, err
}

func (s ClusterLeaseDBClock) TryAcquireClusterLease(ctx context.Context, function string, resourceID int64, nodeID, holder string, ttl int64) (*ClusterLease, error) {
	return s.Store.tryAcquireClusterLease(ctx, function, resourceID, nodeID, holder, ttl, readClusterLeaseDBTime, 0, false)
}

// RenewClusterLease returns the updated token with the actual persisted expiry,
// or nil on refusal. A nil motionActive leaves the persisted flag unchanged.
func (s ClusterLeaseDBClock) RenewClusterLease(ctx context.Context, lease ClusterLease, ttl int64, motionActive *bool) (*ClusterLease, error) {
	return s.Store.renewClusterLease(ctx, lease, ttl, readClusterLeaseDBTime, motionActive)
}

func (s ClusterLeaseDBClock) ReleaseClusterLease(ctx context.Context, lease ClusterLease) (bool, error) {
	return s.Store.releaseClusterLease(ctx, lease, readClusterLeaseDBTime)
}

// The first two predicates use the assignment's unique index. Identity fields
// are matched byte-for-byte in Go under the lock, not using MySQL's collation.
const lockClusterLease = "SELECT id, `function`, owner_node_id, generation, expires_at, holder, transfer_node_id, transfer_expires_at" +
	" FROM assignments WHERE `function` = ? AND resource_id = ? FOR UPDATE"

const insertClusterLease = "INSERT INTO assignments (`function`, resource_id, owner_node_id, generation, expires_at, updated_at, holder, motion_active)" +
	" VALUES (?, ?, ?, 1, ?, ?, ?, FALSE)"

const takeClusterLease = `UPDATE assignments
SET owner_node_id = ?, generation = ?, expires_at = ?, updated_at = ?, holder = ?,
    motion_active = FALSE, transfer_node_id = NULL, transfer_expires_at = NULL WHERE id = ?`

const extendClusterLease = `UPDATE assignments SET expires_at = ?, updated_at = ? WHERE id = ?`
const extendClusterLeaseMotion = `UPDATE assignments SET expires_at = ?, updated_at = ?, motion_active = ? WHERE id = ?`

const clearClusterLease = `UPDATE assignments SET owner_node_id = NULL, expires_at = 0, holder = NULL, motion_active = FALSE`

type clusterLeaseRow struct {
	id, generation, expiresAt int64
	function                  string
	owner, holder, recipient  sql.NullString
	transferExpiresAt         sql.NullInt64
}

func (r *clusterLeaseRow) ownedBy(nodeID, holder string) bool {
	return r.owner.Valid && r.owner.String == nodeID && r.holder.Valid && r.holder.String == holder
}

func (r *clusterLeaseRow) matches(lease ClusterLease) bool {
	return r != nil && r.function == lease.Function && r.generation == lease.Generation && r.ownedBy(lease.OwnerNodeID, lease.Holder)
}

// TryAcquireClusterLease creates a lease, extends the same live process's lease,
// or takes an unowned/expired lease unless reserved for a different recipient.
// It returns nil on refusal. Holder must be a nonempty per-process token; even
// the same node ID cannot extend a live lease without the exact stored token.
// As in the pinned runner, ttl and now are caller-supplied Unix seconds (ttl is
// a duration in seconds). The caller must supply a consistent clock across peers.
func (s Store) TryAcquireClusterLease(ctx context.Context, function string, resourceID int64, nodeID, holder string, ttl, now int64) (*ClusterLease, error) {
	if !validClusterLeaseTTL(ttl, now) {
		return nil, ErrInvalidClusterLease
	}
	return s.tryAcquireClusterLease(ctx, function, resourceID, nodeID, holder, ttl, fixedClusterLeaseTime(now), 0, false)
}

func (s Store) tryAcquireClusterLease(ctx context.Context, function string, resourceID int64, nodeID, holder string, ttl int64, clock clusterLeaseClock, heartbeat int64, requireReady bool) (*ClusterLease, error) {
	if !validClusterLeaseIdentity(function, resourceID, nodeID, holder) || ttl <= 0 {
		return nil, ErrInvalidClusterLease
	}
	lease := ClusterLease{Function: function, ResourceID: resourceID, OwnerNodeID: nodeID, Holder: holder}
	ok, err := s.mutateClusterLease(ctx, "acquire", function, resourceID, func(tx *sql.Tx, row *clusterLeaseRow) (bool, error) {
		// A reservation is not authority for a stale receiver to start work.
		var now int64
		var err error
		if requireReady || (heartbeat > 0 && row != nil && row.recipient.Valid && row.recipient.String == nodeID) {
			var ready bool
			now, ready, err = cameraReceiverTime(ctx, tx, function, nodeID, heartbeat)
			if !ready {
				return false, err
			}
		} else {
			now, err = clock(ctx, tx)
		}
		if err != nil {
			return false, err
		}
		if !validClusterLeaseTTL(ttl, now) {
			return false, ErrInvalidClusterLease
		}
		lease.ExpiresAt = now + ttl
		switch {
		case row == nil:
			lease.Generation = 1
			_, err := tx.ExecContext(ctx, insertClusterLease, function, resourceID, nodeID, lease.ExpiresAt, now, holder)
			return true, err
		case row.function != function:
			// A different key spelling may occupy this slot under the unique index.
			return false, nil
		case row.owner.Valid && row.expiresAt > now:
			if !row.ownedBy(nodeID, holder) {
				return false, nil
			}
			lease.Generation = row.generation
			_, err := tx.ExecContext(ctx, extendClusterLease, lease.ExpiresAt, now, row.id)
			return true, err
		default:
			if row.recipient.Valid && row.recipient.String != nodeID && row.transferExpiresAt.Valid && row.transferExpiresAt.Int64 > now {
				return false, nil
			}
			if row.generation == math.MaxInt64 {
				return false, errors.New("cluster lease generation exhausted")
			}
			lease.Generation = row.generation + 1
			_, err := tx.ExecContext(ctx, takeClusterLease, nodeID, lease.Generation, lease.ExpiresAt, now, holder, row.id)
			return true, err
		}
	})
	if err != nil || !ok {
		return nil, err
	}
	return &lease, nil
}

// RenewClusterLease extends only a live lease owned by the exact process and
// generation. A nil motionActive leaves the persisted motion flag unchanged.
func (s Store) RenewClusterLease(ctx context.Context, lease ClusterLease, ttl, now int64, motionActive *bool) (bool, error) {
	if !validClusterLeaseTTL(ttl, now) {
		return false, ErrInvalidClusterLease
	}
	renewed, err := s.renewClusterLease(ctx, lease, ttl, fixedClusterLeaseTime(now), motionActive)
	return renewed != nil, err
}

func (s Store) renewClusterLease(ctx context.Context, lease ClusterLease, ttl int64, clock clusterLeaseClock, motionActive *bool) (*ClusterLease, error) {
	if !validClusterLeaseToken(lease) || ttl <= 0 {
		return nil, ErrInvalidClusterLease
	}
	ok, err := s.mutateClusterLease(ctx, "renew", lease.Function, lease.ResourceID, func(tx *sql.Tx, row *clusterLeaseRow) (bool, error) {
		if !row.matches(lease) {
			return false, nil
		}
		now, err := clock(ctx, tx)
		if err != nil {
			return false, err
		}
		if !validClusterLeaseTTL(ttl, now) {
			return false, ErrInvalidClusterLease
		}
		if row.expiresAt <= now {
			return false, nil
		}
		lease.ExpiresAt = now + ttl
		if motionActive != nil {
			_, err := tx.ExecContext(ctx, extendClusterLeaseMotion, lease.ExpiresAt, now, *motionActive, row.id)
			return true, err
		}
		_, err = tx.ExecContext(ctx, extendClusterLease, lease.ExpiresAt, now, row.id)
		return true, err
	})
	if err != nil || !ok {
		return nil, err
	}
	return &lease, nil
}

// ReleaseClusterLease clears the exact process/generation even if already
// expired. It preserves generation and any handoff reservation. A nil now
// leaves updated_at untouched; false means there was no matching owner.
func (s Store) ReleaseClusterLease(ctx context.Context, lease ClusterLease, now *int64) (bool, error) {
	var clock clusterLeaseClock
	if now != nil {
		clock = func(context.Context, *sql.Tx) (int64, error) { return *now, nil }
	}
	return s.releaseClusterLease(ctx, lease, clock)
}

func (s Store) releaseClusterLease(ctx context.Context, lease ClusterLease, clock clusterLeaseClock) (bool, error) {
	if !validClusterLeaseToken(lease) {
		return false, ErrInvalidClusterLease
	}
	return s.mutateClusterLease(ctx, "release", lease.Function, lease.ResourceID, func(tx *sql.Tx, row *clusterLeaseRow) (bool, error) {
		if !row.matches(lease) {
			return false, nil
		}
		if clock != nil {
			now, err := clock(ctx, tx)
			if err != nil {
				return false, err
			}
			_, err = tx.ExecContext(ctx, clearClusterLease+`, updated_at = ? WHERE id = ?`, now, row.id)
			return true, err
		}
		_, err := tx.ExecContext(ctx, clearClusterLease+` WHERE id = ?`, row.id)
		return true, err
	})
}

func validClusterLeaseIdentity(function string, resourceID int64, nodeID, holder string) bool {
	return validClusterLeaseString(function, 32) && resourceID >= math.MinInt32 && resourceID <= math.MaxInt32 &&
		validClusterLeaseString(nodeID, 64) && validClusterLeaseString(holder, 64)
}

func validClusterLeaseString(s string, maxRunes int) bool {
	return s != "" && utf8.ValidString(s) && utf8.RuneCountInString(s) <= maxRunes
}

func validClusterLeaseToken(lease ClusterLease) bool {
	return lease.Generation > 0 && validClusterLeaseIdentity(lease.Function, lease.ResourceID, lease.OwnerNodeID, lease.Holder)
}

func validClusterLeaseTTL(ttl, now int64) bool {
	return ttl > 0 && now <= math.MaxInt64-ttl
}

// Hold the record lock from fence check through mutation. With READ COMMITTED,
// concurrent inserts into a missing slot race on the unique key; the loser
// rolls back and re-reads in a fresh transaction. Matched no-op updates are
// still successes, regardless of the connection's clientFoundRows setting.
func (s Store) mutateClusterLease(ctx context.Context, op, function string, resourceID int64, mutate func(*sql.Tx, *clusterLeaseRow) (bool, error)) (bool, error) {
	if s.DB == nil {
		return false, ErrNoDB
	}
	var err error
	for attempt := 0; attempt < clusterLeaseAttempts; attempt++ {
		var ok bool
		ok, err = s.clusterLeaseTransaction(ctx, function, resourceID, mutate)
		if err == nil {
			return ok, nil
		}
		var dbErr *mysql.MySQLError
		if ctx.Err() != nil || !errors.As(err, &dbErr) || (dbErr.Number != 1213 && !(op == "acquire" && dbErr.Number == 1062)) {
			break
		}
	}
	return false, fmt.Errorf("%s cluster lease: %w", op, err)
}

func lockClusterLeaseRow(ctx context.Context, tx *sql.Tx, function string, resourceID int64) (*clusterLeaseRow, error) {
	r := new(clusterLeaseRow)
	err := tx.QueryRowContext(ctx, lockClusterLease, function, resourceID).Scan(&r.id, &r.function,
		&r.owner, &r.generation, &r.expiresAt, &r.holder, &r.recipient, &r.transferExpiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return r, err
}

func (s Store) clusterLeaseTransaction(ctx context.Context, function string, resourceID int64, mutate func(*sql.Tx, *clusterLeaseRow) (bool, error)) (bool, error) {
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	r, err := lockClusterLeaseRow(ctx, tx, function, resourceID)
	if err != nil {
		return false, err
	}
	ok, err := mutate(tx, r)
	if err != nil || !ok {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}
