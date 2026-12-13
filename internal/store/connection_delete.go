package store

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"strconv"
)

const ErrConnectionDeleteLocked Error = "connection is outside the quiescent deletion scope"

func (s Store) DeleteConnection(ctx context.Context, p Principal, id int64) error {
	_, err := s.DeleteConnections(ctx, p, []int64{id}, false)
	return err
}

// DeleteConnections requires an isolated deployment without provider workers.
// Preflight the entire batch before touching even the credentials. Partial mode
// skips policy failures only; any storage error aborts the transaction.
func (s Store) DeleteConnections(ctx context.Context, p Principal, ids []int64, partial bool) ([]error, error) {
	if p.UserID <= 0 || p.Role != "user" && p.Role != "admin" {
		return nil, ErrForbidden
	}
	if len(ids) == 0 || len(ids) > MaxConnectionBulk {
		return nil, ErrInvalidPage
	}
	if !partial && (ids[0] <= 0 || ids[0] > math.MaxInt32) {
		return nil, ErrConnectionNotFound
	}
	if s.DB == nil {
		return nil, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	results := make([]error, len(ids))
	var ready []connectionDeletion
	for i, id := range ids {
		row, err := lockConnectionDeletion(ctx, tx, p, id)
		if err == nil {
			ready = append(ready, row)
			continue
		}
		if !partial || err != ErrConnectionNotFound && err != ErrConnectionNotManageable && err != ErrConnectionDeleteLocked {
			return nil, err
		}
		results[i] = err
	}
	if len(ready) == 0 {
		return results, nil
	}
	for _, row := range ready {
		if err := row.remove(ctx, tx); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return results, nil
}

type connectionDeletion struct {
	id, owner, credentials int64
}

func lockConnectionDeletion(ctx context.Context, tx *sql.Tx, p Principal, id int64) (connectionDeletion, error) {
	row := connectionDeletion{id: id}
	if id <= 0 || id > math.MaxInt32 {
		return row, ErrConnectionNotFound
	}
	visible, args := connectionVisibility(p)
	var enabled int64
	err := tx.QueryRowContext(ctx, `SELECT c.uid, c.enabled`+connectionFrom+visible+` AND c.id = ? FOR UPDATE`, append(args, id)...).Scan(&row.owner, &enabled)
	if errors.Is(err, sql.ErrNoRows) {
		return row, ErrConnectionNotFound
	}
	if err != nil {
		return row, err
	}
	if p.Role != "admin" && row.owner != p.UserID {
		return row, ErrConnectionNotManageable
	}
	if enabled != 0 || row.owner <= 0 {
		return row, ErrConnectionDeleteLocked
	}

	// Cameras reference resources, never the connection directly. Guard every
	// resource and switch (including disabled ones) against FK cascades, and
	// lock polymorphic references even when absent under repeatable read.
	for _, check := range []struct {
		query string
		key   any
	}{
		{`SELECT 1 FROM connection_resources WHERE connection_id = ? LIMIT 1 FOR UPDATE`, id},
		{`SELECT 1 FROM switches WHERE connection_id = ? LIMIT 1 FOR UPDATE`, id},
		{`SELECT 1 FROM invitations WHERE device_type = 'connections' AND device_id = ? LIMIT 1 FOR UPDATE`, id},
		{`SELECT 1 FROM user_tile_layout WHERE tile_key = ? LIMIT 1 FOR UPDATE`, "connection:" + strconv.FormatInt(id, 10)},
		{`SELECT 1 FROM favorites WHERE device_type = 'connections' AND device_id = ? LIMIT 1 FOR UPDATE`, id},
		{`SELECT 1 FROM notification_jobs WHERE device_type = 'connections' AND device_id = ? LIMIT 1 FOR UPDATE`, id},
	} {
		var present int
		err := tx.QueryRowContext(ctx, check.query, check.key).Scan(&present)
		if err == nil {
			return row, ErrConnectionDeleteLocked
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return row, err
		}
	}
	// The optional credential row is keyed by connection_id. Never read or
	// decrypt the payload, or rely on a cascading FK for its removal.
	err = tx.QueryRowContext(ctx, `SELECT 1 FROM connection_credentials WHERE connection_id = ? FOR UPDATE`, id).Scan(&row.credentials)
	if errors.Is(err, sql.ErrNoRows) {
		return row, nil
	}
	return row, err
}

func (row connectionDeletion) remove(ctx context.Context, tx *sql.Tx) error {
	for _, mutation := range []struct {
		query string
		args  []any
		want  int64
	}{
		{`DELETE FROM connection_credentials WHERE connection_id = ?`, []any{row.id}, row.credentials},
		{`DELETE FROM connections WHERE id = ? AND uid = ? AND enabled = 0`, []any{row.id, row.owner}, 1},
	} {
		res, err := tx.ExecContext(ctx, mutation.query, mutation.args...)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n != mutation.want {
			return errors.New("unexpected connection deletion row count")
		}
	}
	return nil
}
