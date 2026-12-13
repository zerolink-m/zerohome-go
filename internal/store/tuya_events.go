package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/providers/tuya"
)

const ErrTuyaEventDB Error = "Tuya event database operation failed"

const lockTuyaConnection = `SELECT c.meta, k.credentials FROM connections AS c
 LEFT JOIN connection_credentials AS k ON k.connection_id = c.id
 WHERE c.id = ? AND c.uid = ? AND c.enabled = 1
 AND CAST(c.provider AS BINARY) = 'tuya_cloud' FOR UPDATE`

const lockTuyaDevice = `SELECT id, is_main, parent, external_switch_channel, state, state_updated_at, notify, name, control_metadata
 FROM switches WHERE connection_id = ? AND owner = ? AND enabled = 1
 AND CAST(external_id AS BINARY) = CAST(? AS BINARY)
 AND CAST(added_by AS BINARY) = 'auto' AND CAST(control_protocol AS BINARY) = 'tuya_cloud'
 ORDER BY is_main DESC, id FOR UPDATE`

const writeTuyaState = `UPDATE switches SET state = ?, state_updated_at = ? WHERE id = ? AND state_updated_at = ?`
const enqueueTuyaChange = `INSERT INTO notification_jobs
(kind, device_type, device_id, message, photo_key, payload, state, attempts,
 available_at, claimed_by, claimed_generation, created_at, updated_at)
VALUES ('tuya', 'switches', ?, ?, NULL, '{"filter":"notify_state_change"}', 'pending', 0, ?, NULL, NULL, ?, ?)`

type tuyaSwitch struct {
	id, state, at, notify int64
	name, code            string
}

// ApplyTuyaEvent handles one authenticated subscription delivery for a trusted
// connection/owner pair. It returns the number of committed state transitions,
// excluding timestamp-only advances. No provider calls or inventory mutations.
func (s Store) ApplyTuyaEvent(ctx context.Context, connectionID, ownerID int64, source tuya.EventSource, envelope []byte, received time.Time) (int, error) {
	if connectionID <= 0 || ownerID <= 0 {
		return 0, tuya.ErrInvalidEvent
	}
	report, err := source.DecodeEvent(envelope, received)
	if err != nil || len(report.Channels) == 0 {
		return 0, err
	}
	if s.DB == nil {
		return 0, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return 0, ErrTuyaEventDB
	}
	defer tx.Rollback()
	var connection syncSnapshot
	err = tx.QueryRowContext(ctx, lockTuyaConnection, connectionID, ownerID).Scan(&connection.meta, &connection.sealed)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, ErrTuyaEventDB
	}
	if connection.sealed.Valid {
		// A sealed record is authoritative. Never fall back to plaintext on failure.
		credentials, err := connection.tuyaCredentials(ownerID, connectionID)
		if err != nil {
			return 0, ErrTuyaEventDB
		}
		if !source.MatchesCredentials(credentials) {
			return 0, nil
		}
	} else {
		var meta map[string]any
		if json.Unmarshal([]byte(connection.meta), &meta) != nil || !source.Matches(meta) {
			return 0, nil
		}
	}
	device, err := lockTuyaSwitches(ctx, tx, connectionID, ownerID, source, report.DeviceID, connection.sealed.Valid)
	if err != nil || len(device) == 0 {
		return 0, err
	}
	master := device[0]
	var changed int
	var latest, aggregate int64
	var observed bool
	for _, child := range device[1:] {
		state, at := child.state, child.at
		// The schema stores seconds. First observation wins ties. Even an
		// unchanged reading must fence older conflicting deliveries after restart.
		if dp, ok := report.Channels[child.code]; ok && dp.At > at {
			observed = true
			state, at = 0, dp.At
			if dp.On {
				state = 1
			}
			if err := child.save(ctx, tx, state, at, received); err != nil {
				return 0, err
			}
			if state != child.state {
				changed++
			}
		}
		aggregate = max(aggregate, state)
		latest = max(latest, at)
	}
	// Roll back the entire report if the persisted master is newer than
	// every child observation. Never commit a partial, contradictory view.
	if !observed || latest < master.at {
		return 0, nil
	}
	// Different children can advance independently, including within one second.
	if aggregate != master.state {
		if err := master.save(ctx, tx, aggregate, latest, received); err != nil {
			return 0, err
		}
		changed++
	}
	if tx.Commit() != nil {
		return 0, ErrTuyaEventDB
	}
	return changed, nil
}

// Reject incomplete or stale inventory rather than deriving a master from a
// subset of children, or using unrecognized report codes as a fallback.
func lockTuyaSwitches(ctx context.Context, tx *sql.Tx, connectionID, ownerID int64, source tuya.EventSource, deviceID string, sealed bool) ([]tuyaSwitch, error) {
	rows, err := tx.QueryContext(ctx, lockTuyaDevice, connectionID, ownerID, deviceID)
	if err != nil {
		return nil, ErrTuyaEventDB
	}
	defer rows.Close()
	var switches []tuyaSwitch
	pending := map[string]bool{}
	for rows.Next() {
		var sw tuyaSwitch
		var main int64
		var parent sql.NullInt64
		var code sql.NullString
		var raw []byte
		if rows.Scan(&sw.id, &main, &parent, &code, &sw.state, &sw.at, &sw.notify, &sw.name, &raw) != nil {
			return nil, ErrTuyaEventDB
		}
		var meta map[string]any
		if sw.state < 0 || sw.state > 1 || json.Unmarshal(raw, &meta) != nil || meta["device_id"] != deviceID {
			return nil, nil
		}
		// Only the exact device + channel shape written by inventory sync can
		// inherit a verified connection's project. Reject partial legacy data.
		if !sealed || len(meta) != 2 {
			uid, present := meta["tuya_uid"]
			if !source.MatchesProject(meta) || present && uid != source.TuyaUID {
				return nil, nil
			}
		}
		if len(switches) == 0 {
			if main != 1 || parent.Valid || code.Valid {
				return nil, nil
			}
			codes, _ := meta["dp_codes"].([]any)
			if len(codes) == 0 {
				return nil, nil
			}
			for _, item := range codes {
				dp, _ := item.(string)
				if !tuya.ValidSwitchChannel(dp) || pending[dp] {
					return nil, nil
				}
				pending[dp] = true
			}
		} else {
			sw.code = code.String
			if main != 0 || !parent.Valid || parent.Int64 != switches[0].id || !pending[sw.code] || meta["dp_code"] != sw.code {
				return nil, nil
			}
			delete(pending, sw.code)
		}
		switches = append(switches, sw)
	}
	if rows.Err() != nil {
		return nil, ErrTuyaEventDB
	}
	if len(pending) != 0 {
		return nil, nil
	}
	return switches, nil
}

func (sw tuyaSwitch) save(ctx context.Context, tx *sql.Tx, state, at int64, received time.Time) error {
	res, err := tx.ExecContext(ctx, writeTuyaState, state, at, sw.id, sw.at)
	if err != nil {
		return ErrTuyaEventDB
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return ErrTuyaEventDB
	}
	if sw.notify != 1 || state == sw.state {
		return nil
	}
	label := sw.name
	if label == "" {
		label = strconv.FormatInt(sw.id, 10)
	}
	value := "выключено"
	if state == 1 {
		value = "включено"
	}
	message := fmt.Sprintf("\U0001F50C Устройство %s изменило состояние: %s\n\nВремя: %s", label, value, time.Unix(at, 0).In(received.Location()).Format("02.01.2006 15:04:05"))
	now := received.Unix()
	if _, err := tx.ExecContext(ctx, enqueueTuyaChange, sw.id, message, now, now, now); err != nil {
		return ErrTuyaEventDB
	}
	return nil
}
