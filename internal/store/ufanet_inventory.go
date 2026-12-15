package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"
	"unicode/utf8"

	"github.com/zerolink-m/zerohome-go/internal/providers/ufanet"
)

const ufanetScope = `id = ? AND uid = ? AND CAST(provider AS BINARY) = 'ufanet-smart-home'`
const readUfanetRevision = `SELECT enabled, sync_revision FROM connections WHERE ` + ufanetScope

// SyncUfanetInventory requires a trusted, already-authorized fixture client for
// this connection. Only AccountClient's projected fields reach the database;
// neither account credentials nor raw fixture envelopes are needed here.
func (s Store) SyncUfanetInventory(ctx context.Context, p Principal, id int64, client *ufanet.AccountClient) error {
	if p.UserID <= 0 || p.Role != "user" && p.Role != "admin" {
		return ErrForbidden
	}
	if id <= 0 {
		return ErrConnectionNotFound
	}
	if s.DB == nil || client == nil {
		return ErrConnectionSync
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var enabled, revision int64
	err := s.DB.QueryRowContext(ctx, readUfanetRevision, id, p.UserID).Scan(&enabled, &revision)
	if err == sql.ErrNoRows {
		return ErrConnectionNotFound
	}
	if err != nil || revision < 0 {
		return ErrConnectionSync
	}
	if enabled != 1 {
		return ErrConnectionDisabled
	}

	// Complete both independent reads before taking any database locks.
	cameras, err := client.ListCameras(ctx)
	if err != nil {
		return ErrConnectionSync
	}
	skuds, err := client.ListSKUDs(ctx)
	if err != nil {
		return ErrConnectionSync
	}
	return s.applyUfanetInventory(ctx, p.UserID, id, revision, cameras, skuds)
}

func (s Store) applyUfanetInventory(ctx context.Context, owner, id, revision int64, cameras, skuds []ufanet.Resource) error {
	if cameras == nil || skuds == nil {
		return ErrConnectionSync
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return ErrConnectionSync
	}
	defer tx.Rollback()
	var enabled, current int64
	err = tx.QueryRowContext(ctx, readUfanetRevision+` FOR UPDATE`, id, owner).Scan(&enabled, &current)
	if err == sql.ErrNoRows || err == nil && (enabled != 1 || current != revision) {
		return ErrConnectionChanged
	}
	if err != nil {
		return ErrConnectionSync
	}

	// Omission is not a removal signal, even for an authenticated empty list.
	at := time.Now().Unix()
	for _, catalog := range [][]ufanet.Resource{cameras, skuds} {
		for _, r := range catalog {
			if err := upsertUfanetResource(ctx, tx, id, r, at); err != nil {
				return err
			}
		}
	}
	res, err := tx.ExecContext(ctx, `UPDATE connections SET status = 'online', last_checked_at = ?,
		last_synced_at = ?, last_sync_error = NULL, updated_at = ?, sync_revision = sync_revision + 1
		WHERE `+ufanetScope+` AND enabled = 1 AND sync_revision = ?`, at, at, at, id, owner, revision)
	if err != nil {
		return ErrConnectionSync
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return ErrConnectionChanged
	}
	if tx.Commit() != nil {
		return ErrConnectionSync
	}
	return nil
}

func upsertUfanetResource(ctx context.Context, tx *sql.Tx, id int64, r ufanet.Resource, at int64) error {
	if utf8.RuneCountInString(r.ExternalID) > 255 {
		return ErrConnectionSync
	}
	caps, err := json.Marshal(r.Capabilities)
	if err != nil {
		return ErrConnectionSync
	}
	attrs, err := json.Marshal(r.Attributes)
	if err != nil {
		return ErrConnectionSync
	}
	// The unique index is case/accent insensitive. Lock using its collation,
	// but never merge distinct provider identifiers that compare equal in SQL.
	var rowID int64
	var kind, external string
	err = tx.QueryRowContext(ctx, `SELECT id, resource_type, external_id FROM connection_resources
		WHERE connection_id = ? AND resource_type = ? AND external_id = ? FOR UPDATE`,
		id, r.ResourceType, r.ExternalID).Scan(&rowID, &kind, &external)
	switch {
	case err == sql.ErrNoRows:
		_, err = tx.ExecContext(ctx, `INSERT INTO connection_resources
			(connection_id, resource_type, external_id, name, capabilities, attributes, available, first_seen_at, last_seen_at)
			VALUES (?, ?, ?, ?, ?, ?, 1, ?, ?)`, id, r.ResourceType, r.ExternalID, r.Name, string(caps), string(attrs), at, at)
	case err == nil && kind == r.ResourceType && external == r.ExternalID:
		_, err = tx.ExecContext(ctx, `UPDATE connection_resources SET name = ?, capabilities = ?, attributes = ?,
			available = 1, last_seen_at = ? WHERE id = ? AND connection_id = ?`, r.Name, string(caps), string(attrs), at, rowID, id)
	default:
		return ErrConnectionSync
	}
	if err != nil {
		return ErrConnectionSync
	}
	return nil
}
