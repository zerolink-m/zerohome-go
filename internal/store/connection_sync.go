package store

import (
	"context"
	"crypto/cipher"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/providers/tuya"
)

const (
	ErrConnectionDisabled Error = "connection disabled"
	ErrConnectionSync     Error = "connection sync unavailable"
	ErrConnectionChanged  Error = "connection changed during sync"
)

// ConnectionSync opts a repository into manual sync. Only trusted application
// wiring may supply the transport; there is deliberately no network default.
type ConnectionSync struct {
	Store
	Transport http.RoundTripper
}

const readSyncConnection = `SELECT c.enabled, c.sync_revision, c.meta, k.credentials
 FROM connections AS c LEFT JOIN connection_credentials AS k ON k.connection_id = c.id AND c.enabled = 1
 WHERE c.id = ? AND c.uid = ? AND CAST(c.provider AS BINARY) = 'tuya_cloud'`
const finishSyncConnection = `UPDATE connections SET status = 'online', last_checked_at = ?, last_synced_at = ?,
 last_sync_error = NULL, updated_at = ?, sync_revision = sync_revision + 1
 WHERE id = ? AND uid = ? AND CAST(provider AS BINARY) = 'tuya_cloud' AND enabled = 1 AND sync_revision = ?`

type syncSnapshot struct {
	enabled, revision int64
	meta              string
	sealed            sql.NullString
}

func (s *syncSnapshot) scan(row *sql.Row) error {
	return row.Scan(&s.enabled, &s.revision, &s.meta, &s.sealed)
}

func openConnectionCredentials(box cipher.AEAD, sealed sql.NullString, owner, id int64, provider string) ([]byte, error) {
	var envelope map[string]string
	if !sealed.Valid || json.Unmarshal([]byte(sealed.String), &envelope) != nil || len(envelope) != 1 || envelope["aes256gcm_v1"] == "" {
		return nil, ErrConnectionSync
	}
	ciphertext, err := base64.StdEncoding.Strict().DecodeString(envelope["aes256gcm_v1"])
	if err != nil {
		return nil, ErrConnectionSync
	}
	plain, err := box.Open(nil, nil, ciphertext, connectionAAD(owner, id, provider))
	if err != nil {
		return nil, ErrConnectionSync
	}
	return plain, nil
}

func (s syncSnapshot) tuyaCredentials(owner, id int64) (map[string]string, error) {
	box, err := connectionBox()
	if err != nil {
		return nil, ErrConnectionKeyUnavailable
	}
	plain, err := openConnectionCredentials(box, s.sealed, owner, id, "tuya_cloud")
	if err != nil {
		return nil, err
	}
	defer clear(plain)
	var credentials, public map[string]string
	if json.Unmarshal(plain, &credentials) != nil || len(credentials) != 4 || json.Unmarshal([]byte(s.meta), &public) != nil || len(public) != 3 {
		return nil, ErrConnectionSync
	}
	for _, k := range []string{"access_id", "endpoint", "tuya_uid"} {
		if public[k] == "" || public[k] != credentials[k] {
			return nil, ErrConnectionSync
		}
	}
	if strings.TrimSpace(credentials["access_secret"]) == "" {
		return nil, ErrConnectionSync
	}
	return credentials, nil
}

func (s syncSnapshot) client(owner, id int64, transport http.RoundTripper) (*tuya.Client, string, error) {
	credentials, err := s.tuyaCredentials(owner, id)
	if err != nil {
		return nil, "", err
	}
	client, err := tuya.NewClient(tuya.ClientConfig{Endpoint: credentials["endpoint"], AccessID: credentials["access_id"], AccessSecret: credentials["access_secret"]}, transport)
	if err != nil {
		return nil, "", ErrConnectionSync
	}
	return client, credentials["tuya_uid"], nil
}

func (s ConnectionSync) SyncConnection(ctx context.Context, p Principal, id int64) (ConnectionMetadata, error) {
	return s.syncConnection(ctx, p, id, time.Now)
}

func (s ConnectionSync) syncConnection(ctx context.Context, p Principal, id int64, now func() time.Time) (ConnectionMetadata, error) {
	var zero ConnectionMetadata
	if p.UserID <= 0 || p.Role != "user" && p.Role != "admin" {
		return zero, ErrForbidden
	}
	return s.syncOwnedConnection(ctx, p.UserID, id, now, &p, nil)
}

// SyncLeasedConnection is for trusted connection_sync workers only. The owner
// is an exact binding, not a principal or a grant to read shared connections.
// confirmed must check the worker's current grant without blocking.
func (s ConnectionSync) SyncLeasedConnection(ctx context.Context, owner, id int64, lease ClusterLease, confirmed func() bool) error {
	if owner <= 0 {
		return ErrForbidden
	}
	if lease.Function != "connection_sync" || lease.ResourceID != 0 || !validClusterLeaseToken(lease) || confirmed == nil || !confirmed() {
		return ErrInvalidClusterLease
	}
	_, err := s.syncOwnedConnection(ctx, owner, id, time.Now, nil, &connectionFence{lease, confirmed})
	return err
}

type connectionFence struct {
	lease     ClusterLease
	confirmed func() bool
}

func (f connectionFence) lock(ctx context.Context, tx *sql.Tx) (int64, error) {
	row, err := lockClusterLeaseRow(ctx, tx, f.lease.Function, f.lease.ResourceID)
	if err != nil || !row.matches(f.lease) {
		return 0, ErrInvalidClusterLease
	}
	return row.expiresAt, f.checkLocked(ctx, tx, row.expiresAt)
}

func (f connectionFence) checkLocked(ctx context.Context, tx *sql.Tx, expiresAt int64) error {
	// A statement clock sampled in the locking SELECT predates its lock wait.
	now, err := readClusterLeaseDBTime(ctx, tx)
	if err != nil || expiresAt <= now || !f.confirmed() {
		return ErrInvalidClusterLease
	}
	return ctx.Err()
}

func (s ConnectionSync) syncOwnedConnection(ctx context.Context, owner, id int64, now func() time.Time, manual *Principal, fence *connectionFence) (ConnectionMetadata, error) {
	var zero ConnectionMetadata
	if id <= 0 {
		return zero, ErrConnectionNotFound
	}
	if s.DB == nil || s.Transport == nil {
		return zero, ErrConnectionSync
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var before, current syncSnapshot
	err := before.scan(s.DB.QueryRowContext(ctx, readSyncConnection, id, owner))
	if err == sql.ErrNoRows {
		return zero, ErrConnectionNotFound
	}
	if err != nil || before.revision < 0 {
		return zero, ErrConnectionSync
	}
	if before.enabled != 1 {
		return zero, ErrConnectionDisabled
	}
	client, uid, err := before.client(owner, id, s.Transport)
	if err != nil {
		return zero, err
	}
	if fence != nil {
		// Refuse stale assignments before provider I/O, but release the lock
		// immediately so that discovery cannot block renewals or takeover.
		tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			return zero, ErrInvalidClusterLease
		}
		_, err = fence.lock(ctx, tx)
		if tx.Rollback() != nil || err != nil {
			return zero, ErrInvalidClusterLease
		}
	}
	started := now().Unix()
	devices, err := client.DiscoverSwitches(ctx, uid)
	if ctx.Err() != nil {
		return zero, ctx.Err()
	}
	if err != nil {
		return zero, ErrConnectionSync
	}
	for _, d := range devices {
		if d.SpecificationError != nil || d.StatusError != nil || d.On == nil || len(d.Channels) == 0 || len(d.ID) > 255 {
			return zero, ErrConnectionSync
		}
		for _, ch := range d.Channels {
			if ch.On == nil {
				return zero, ErrConnectionSync
			}
		}
	}
	// Never hold database locks across cloud I/O. Fence configuration changes,
	// credential replacement and competing syncs before touching switches.
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return zero, ErrConnectionSync
	}
	defer tx.Rollback()
	err = current.scan(tx.QueryRowContext(ctx, readSyncConnection+` FOR UPDATE`, id, owner))
	if err == sql.ErrNoRows || err == nil && current != before {
		return zero, ErrConnectionChanged
	}
	if err != nil {
		return zero, ErrConnectionSync
	}
	var expiresAt int64
	if fence != nil {
		expiresAt, err = fence.lock(ctx, tx)
		if err != nil {
			return zero, err
		}
	}
	at := now().Unix()
	if err := saveConnectionInventory(ctx, tx, owner, id, devices, started, at); err != nil {
		return zero, err
	}
	res, err := tx.ExecContext(ctx, finishSyncConnection, at, at, at, id, owner, before.revision)
	if err != nil {
		return zero, ErrConnectionSync
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return zero, ErrConnectionChanged
	}
	var row ConnectionMetadata
	if fence != nil {
		// Still holding the assignment lock. Recheck after any inventory
		// lock waits; neither a pending renewal nor a stale clock suffices.
		if err := fence.checkLocked(ctx, tx, expiresAt); err != nil {
			return zero, err
		}
	} else {
		rows, err := getConnections(ctx, tx, *manual, []int64{id})
		if err != nil || len(rows) != 1 {
			return zero, ErrConnectionSync
		}
		row = rows[0]
		if row.UID != owner || row.Provider != "tuya_cloud" || row.Enabled != 1 || row.Status != "online" || row.LastSyncedAt == nil || *row.LastSyncedAt != at || row.LastSyncError != nil {
			return zero, ErrConnectionSync
		}
		row = row.ForPrincipal(*manual)
	}
	if tx.Commit() != nil {
		return zero, ErrConnectionSync
	}
	return row, nil
}
