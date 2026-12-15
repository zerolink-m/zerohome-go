package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/providers/tuya/local"
)

// Only a standalone manual outlet has the unambiguous Python DPS 1 mapping.
const localOutletFrom = ` FROM switches AS sw
 JOIN users AS u ON u.id = sw.owner`
const localOutletWhere = `
 WHERE sw.id = ? AND sw.enabled = 1 AND u.allow_tuya_local = 1
 AND CAST(sw.control_protocol AS BINARY) = 'tuya_local' AND CAST(sw.added_by AS BINARY) = 'user'
 AND sw.connection_id IS NULL AND sw.external_id IS NULL AND sw.external_switch_channel IS NULL
 AND sw.is_main = 0 AND sw.parent IS NULL
 AND NOT EXISTS (SELECT 1 FROM switches AS child WHERE child.parent = sw.id`
const localOutletQuery = `SELECT sw.control_metadata` + localOutletFrom + localOutletWhere + `)`

// Lock the child lookup too: an outer FOR UPDATE doesn't lock subqueries.
const refreshOutlet = `SELECT sw.owner, sw.control_metadata, sw.added_at, sw.updated_at,
 sw.state, sw.state_updated_at, sess.last_seen` + localOutletFrom + `
 JOIN sessions AS sess ON sess.id = ? AND sess.uid = ? AND sess.token_hash IS NOT NULL
 JOIN users AS actor ON actor.id = sess.uid AND CAST(actor.role AS BINARY) = ?
 AND (actor.id = sw.owner OR CAST(actor.role AS BINARY) = 'admin')` + localOutletWhere

const ErrSwitchObservationStale Error = "stale switch observation"

type outletSnapshot struct {
	owner                           int64
	metadata                        string
	added, updated, state, observed int64
}

// ReadTuyaLocalSwitchState is an explicit, read-only observation for an
// authenticated owner or admin. The caller must independently authorize and
// bind the transport to the device. It is not an HTTP refresh endpoint: item
// GET reads stored state, and POST /state is a command, not a query. This
// method neither persists the observation nor runs a synchronization worker.
func (s Store) ReadTuyaLocalSwitchState(ctx context.Context, p Principal, id int64, transport local.Transport) (int64, error) {
	if err := s.checkOutletRead(p, id, transport); err != nil {
		return 0, err
	}
	query, args := localOutletQuery, []any{id}
	if p.Role != "admin" {
		query += ` AND sw.owner = ?`
		args = append(args, p.UserID)
	}
	var raw []byte
	err := s.DB.QueryRowContext(ctx, query, args...).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrSwitchNotFound
	}
	if err != nil {
		return 0, err
	}

	return queryOutlet(ctx, raw, transport)
}

func (s Store) checkOutletRead(p Principal, id int64, transport local.Transport) error {
	if p.UserID <= 0 || p.Role != "user" && p.Role != "admin" {
		return ErrForbidden
	}
	if id <= 0 || id > math.MaxInt32 {
		return ErrSwitchNotFound
	}
	if transport.Exchange == nil {
		return local.ErrScope
	}
	if s.DB == nil {
		return ErrNoDB
	}
	return nil
}

// RefreshTuyaLocalSwitchState persists only confirmed DPS 1 observations.
// As for ReadTuyaLocalSwitchState, callers must independently scope transport.
func (s Store) RefreshTuyaLocalSwitchState(ctx context.Context, p Principal, id int64, transport local.Transport) (int64, error) {
	return s.refreshTuyaLocalSwitchState(ctx, p, id, transport, time.Now)
}

func (s Store) refreshTuyaLocalSwitchState(ctx context.Context, p Principal, id int64, transport local.Transport, now func() time.Time) (int64, error) {
	if p.SessionID <= 0 {
		return 0, ErrTokenInvalid
	}
	if err := s.checkOutletRead(p, id, transport); err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	args := []any{p.SessionID, p.UserID, p.Role, id}
	before, err := scanOutlet(s.DB.QueryRowContext(ctx, refreshOutlet+`)`, args...), now)
	if err != nil {
		return 0, err
	}
	// Never hold database locks across an exchange. Timestamp the response
	// before waiting for locks; first observation wins same-second ties.
	state, err := queryOutlet(ctx, []byte(before.metadata), transport)
	if err != nil {
		return 0, err
	}
	at := now().Unix()
	if err := s.persistOutlet(ctx, args, id, before, state, at, now); err != nil {
		return 0, err
	}
	return state, nil
}

func (s Store) persistOutlet(ctx context.Context, args []any, id int64, before outletSnapshot, state, at int64, now func() time.Time) error {
	if at <= before.observed {
		return ErrSwitchObservationStale
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	current, err := scanOutlet(tx.QueryRowContext(ctx, refreshOutlet+` FOR UPDATE) FOR UPDATE`, args...), now)
	if err != nil {
		return err
	}
	if current != before {
		return ErrSwitchObservationStale
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, writeTuyaState, state, at, id, current.observed)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrSwitchObservationStale
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	return nil
}

func scanOutlet(row *sql.Row, now func() time.Time) (outletSnapshot, error) {
	var sw outletSnapshot
	var seen int64
	err := row.Scan(&sw.owner, &sw.metadata, &sw.added, &sw.updated, &sw.state, &sw.observed, &seen)
	if errors.Is(err, sql.ErrNoRows) {
		return outletSnapshot{}, ErrSwitchNotFound
	}
	if err != nil {
		return outletSnapshot{}, err
	}
	if seen <= idleCutoff(now()) {
		return outletSnapshot{}, ErrTokenExpired
	}
	return sw, nil
}

func outletMetadata(raw []byte) (local.Metadata, error) {
	// Require the manual switch schema, not a permissive struct decode that
	// would ignore additional channel selectors. Older rows may omit version.
	var meta map[string]any
	if json.Unmarshal(raw, &meta) != nil || meta == nil {
		return local.Metadata{}, local.ErrMetadata
	}
	if _, present := meta["version"]; !present {
		meta["version"] = "3.3"
	}
	if _, ok := manualTuyaMetadata("tuya_local", meta); !ok {
		return local.Metadata{}, local.ErrMetadata
	}
	return local.Metadata{
		DeviceID: meta["device_id"].(string), IP: meta["ip"].(string),
		LocalKey: meta["local_key"].(string), Version: meta["version"].(string),
	}, nil
}

func queryOutlet(ctx context.Context, raw []byte, transport local.Transport) (int64, error) {
	outlet, err := outletMetadata(raw)
	if err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	status, err := local.ReadStatus(ctx, outlet, transport, 1)
	if err != nil {
		return 0, err
	}
	if status[1] {
		return 1, nil
	}
	return 0, nil
}
