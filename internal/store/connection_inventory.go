package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"reflect"
	"unicode/utf8"

	"github.com/zerolink-m/zerohome-go/internal/providers/tuya"
)

const inventoryScope = `connection_id = ? AND owner = ? AND CAST(added_by AS BINARY) = 'auto' AND CAST(control_protocol AS BINARY) = 'tuya_cloud'`
const lockInventory = `SELECT id, external_id, external_switch_channel, is_main, parent, state, state_updated_at, control_metadata
 FROM switches WHERE ` + inventoryScope + ` ORDER BY id FOR UPDATE`
const insertInventory = `INSERT INTO switches
 (owner, name, enabled, notify, control_protocol, control_metadata, state, state_updated_at,
 added_by, connection_id, external_id, is_main, parent, external_switch_channel, added_at, updated_at)
 VALUES (?, ?, 1, 0, 'tuya_cloud', ?, ?, ?, 'auto', ?, ?, ?, ?, ?, ?, ?)`
const updateInventory = `UPDATE switches SET control_metadata = ?, state = ?, state_updated_at = ?, updated_at = ? WHERE id = ? AND ` + inventoryScope

type inventoryKey struct{ device, channel string }
type inventoryRow struct {
	id, state, observed int64
	parent              sql.NullInt64
	meta                []byte
}

func readInventory(ctx context.Context, tx *sql.Tx, owner, id int64) (map[inventoryKey]inventoryRow, error) {
	rows, err := tx.QueryContext(ctx, lockInventory, id, owner)
	if err != nil {
		return nil, ErrConnectionSync
	}
	defer rows.Close()
	existing := make(map[inventoryKey]inventoryRow)
	for rows.Next() {
		var r inventoryRow
		var device string
		var channel sql.NullString
		var main int64
		if rows.Scan(&r.id, &device, &channel, &main, &r.parent, &r.state, &r.observed, &r.meta) != nil {
			return nil, ErrConnectionSync
		}
		key := inventoryKey{device, channel.String}
		_, duplicate := existing[key]
		master := main == 1 && !channel.Valid && !r.parent.Valid
		child := main == 0 && channel.String != "" && r.parent.Valid
		if duplicate || device == "" || r.id <= 0 || !master && !child {
			return nil, ErrConnectionSync
		}
		existing[key] = r
	}
	if rows.Err() != nil {
		return nil, ErrConnectionSync
	}
	return existing, nil
}

// Only the cloud device and channel identifiers belong in switch metadata.
// Never replicate project credentials or overwrite user names, notify or enabled.
func saveConnectionInventory(ctx context.Context, tx *sql.Tx, owner, id int64, devices []tuya.SwitchDevice, started, at int64) error {
	existing, err := readInventory(ctx, tx, owner, id)
	if err != nil {
		return err
	}
	save := func(key inventoryKey, name string, on bool, parent sql.NullInt64, meta map[string]any) (int64, error) {
		raw, err := json.Marshal(meta)
		if err != nil {
			return 0, ErrConnectionSync
		}
		var state int64
		if on {
			state = 1
		}
		old, found := existing[key]
		if !found {
			if utf8.RuneCountInString(name) > 255 {
				return 0, ErrConnectionSync
			}
			channel := sql.NullString{String: key.channel, Valid: parent.Valid}
			res, err := tx.ExecContext(ctx, insertInventory, owner, name, string(raw), state, at, id, key.device, !parent.Valid, parent, channel, at, at)
			if err != nil {
				return 0, ErrConnectionSync
			}
			newID, err := res.LastInsertId()
			if err != nil || newID <= 0 {
				return 0, ErrConnectionSync
			}
			return newID, nil
		}
		delete(existing, key)
		// A concurrent state report must not be overwritten by an older scan.
		if old.parent != parent || old.state != state && old.observed >= started {
			return 0, ErrConnectionChanged
		}
		observed := old.observed
		if old.state != state {
			observed = at
		} else {
			var previous map[string]any
			if json.Unmarshal(old.meta, &previous) == nil && reflect.DeepEqual(previous, meta) {
				return old.id, nil
			}
		}
		res, err := tx.ExecContext(ctx, updateInventory, string(raw), state, observed, at, old.id, id, owner)
		if err != nil {
			return 0, ErrConnectionSync
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			return 0, ErrConnectionSync
		}
		return old.id, nil
	}
	for _, d := range devices {
		codes := make([]any, len(d.Channels))
		for i, ch := range d.Channels {
			codes[i] = ch.Code
		}
		master, err := save(inventoryKey{device: d.ID}, d.Name, *d.On, sql.NullInt64{}, map[string]any{"device_id": d.ID, "dp_codes": codes})
		if err != nil {
			return err
		}
		for _, ch := range d.Channels {
			_, err := save(inventoryKey{d.ID, ch.Code}, ch.Name, *ch.On, sql.NullInt64{Int64: master, Valid: true}, map[string]any{"device_id": d.ID, "dp_code": ch.Code})
			if err != nil {
				return err
			}
		}
	}
	// Omission is not proof of removal. Roll back rather than delete switches,
	// cascade to unrelated children, or claim a reconciled inventory.
	if len(existing) != 0 {
		return ErrConnectionSync
	}
	return nil
}
