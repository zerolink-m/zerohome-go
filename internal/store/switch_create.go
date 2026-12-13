package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	ErrInvalidSwitchCreate   Error = "invalid manual switch"
	ErrSwitchTuyaLocalDenied Error = "local Tuya not allowed"
	ErrSwitchAddressDenied   Error = "local switch address not allowed"
)

// ManualSwitch snapshots the sanitized metadata (including owner-only secrets).
// The caller cannot supply an owner, a connection, or a synchronized channel.
type ManualSwitch struct {
	name, protocol  string
	enabled, notify int64
	metadata        string
	needsLocal      bool
}

type SwitchCreateResult struct {
	Switch SwitchMetadata
	Err    error
}

func NewManualSwitch(name string, enabled, notify int64, protocol string, meta map[string]any) (ManualSwitch, error) {
	var empty ManualSwitch
	if !utf8.ValidString(name) || utf8.RuneCountInString(name) > 255 || enabled < 0 || enabled > 1 || notify < 0 || notify > 1 {
		return empty, ErrInvalidSwitchCreate
	}
	input := ManualSwitch{name: name, enabled: enabled, notify: notify, protocol: protocol}
	var clean map[string]any
	var ok bool
	switch protocol {
	case "tuya_local", "tuya_cloud":
		clean, ok = manualTuyaMetadata(protocol, meta)
	case "custom":
		clean, input.needsLocal, ok = manualCustomMetadata(meta)
	}
	if !ok {
		return empty, ErrInvalidSwitchCreate
	}
	raw, err := json.Marshal(clean)
	if err != nil {
		return empty, ErrInvalidSwitchCreate
	}
	input.metadata = string(raw)
	return input, nil
}

func switchText(value any, min, max int) bool {
	s, ok := value.(string)
	if !ok || !utf8.ValidString(s) {
		return false
	}
	n := utf8.RuneCountInString(s)
	return n >= min && n <= max
}

func manualTuyaMetadata(protocol string, meta map[string]any) (map[string]any, bool) {
	if !switchText(meta["device_id"], 1, 64) {
		return nil, false
	}
	if protocol == "tuya_local" {
		return meta, len(meta) == 4 && switchText(meta["ip"], 1, 255) && switchText(meta["local_key"], 1, 64) && switchText(meta["version"], 1, 8)
	}
	if !switchText(meta["access_id"], 1, 64) || !switchText(meta["access_secret"], 1, 64) || !switchText(meta["endpoint"], 1, 255) {
		return nil, false
	}
	endpoint := strings.ToLower(meta["endpoint"].(string))
	endpoint = strings.TrimRight(strings.TrimPrefix(strings.TrimPrefix(endpoint, "https://"), "http://"), "/")
	switch endpoint {
	case "cn", "us", "us-e", "eu", "eu-w", "in", "sg",
		"openapi.tuyacn.com", "openapi.tuyaus.com", "openapi-ueaz.tuyaus.com", "openapi.tuyaeu.com",
		"openapi-weaz.tuyaeu.com", "openapi.tuyain.com", "openapi-sg.iotbing.com":
	default:
		return nil, false
	}
	clean := map[string]any{"dp_code": nil, "dp_codes": nil, "region": nil}
	for k, v := range meta {
		switch k {
		case "device_id", "access_id", "access_secret", "endpoint":
		case "region":
			if v != nil && !switchText(v, 1, 8) {
				return nil, false
			}
		case "dp_code":
			if v != nil && !switchText(v, 1, 64) {
				return nil, false
			}
		case "dp_codes":
			if v != nil {
				codes, ok := v.([]any)
				if !ok || len(codes) == 0 || len(codes) > 64 || meta["dp_code"] != nil {
					return nil, false
				}
				for _, code := range codes {
					if text, ok := code.(string); !ok || text == "" || !utf8.ValidString(text) {
						return nil, false
					}
				}
			}
		default:
			return nil, false
		}
		clean[k] = v
	}
	return clean, true
}

const lockSwitchOwner = `SELECT COALESCE(allow_tuya_local, 0), local_connections_allowed FROM users WHERE id = ? FOR UPDATE`
const insertManualSwitch = `INSERT INTO switches
 (owner, name, enabled, notify, control_protocol, control_metadata, state, state_updated_at,
 added_by, connection_id, external_id, is_main, parent, external_switch_channel, added_at, updated_at)
 VALUES (?, ?, ?, ?, ?, ?, 0, ?, 'user', NULL, NULL, 0, NULL, NULL, ?, ?)`

// Only permission failures can be skipped. SQL errors abort the entire batch,
// including in partial mode. No provider or device is contacted.
func (s Store) CreateSwitches(ctx context.Context, p Principal, inputs []ManualSwitch, partial bool, now time.Time) ([]SwitchCreateResult, error) {
	if p.UserID <= 0 || p.Role != "user" && p.Role != "admin" {
		return nil, ErrForbidden
	}
	if len(inputs) == 0 || len(inputs) > MaxSwitchBulk {
		return nil, ErrInvalidSwitchCreate
	}
	for _, in := range inputs {
		if len(in.metadata) == 0 {
			return nil, ErrInvalidSwitchCreate
		}
	}
	if s.DB == nil {
		return nil, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var tuya int64
	var local bool
	if err := tx.QueryRowContext(ctx, lockSwitchOwner, p.UserID).Scan(&tuya, &local); err != nil {
		return nil, err
	}
	results := make([]SwitchCreateResult, len(inputs))
	ts := now.Unix()
	inserted := false
	for i, in := range inputs {
		switch {
		case in.protocol == "tuya_local" && tuya != 1:
			results[i].Err = ErrSwitchTuyaLocalDenied
		case in.needsLocal && !local:
			results[i].Err = ErrSwitchAddressDenied
		}
		if results[i].Err != nil {
			if !partial {
				return nil, results[i].Err
			}
			continue
		}
		res, err := tx.ExecContext(ctx, insertManualSwitch, p.UserID, in.name, in.enabled, in.notify, in.protocol, in.metadata, ts, ts, ts)
		if err != nil {
			return nil, err
		}
		id, err := res.LastInsertId()
		if err != nil {
			return nil, err
		}
		if id <= 0 {
			return nil, ErrInvalidSwitchCreate
		}
		results[i].Switch = SwitchMetadata{
			ID: id, Owner: p.UserID, Name: in.name, Enabled: in.enabled, Notify: &in.notify,
			ControlProtocol: &in.protocol, ControlMetadata: json.RawMessage(in.metadata),
			StateUpdatedAt: ts, AddedAt: ts, UpdatedAt: ts,
		}
		inserted = true
	}
	if inserted {
		if err := tx.Commit(); err != nil {
			return nil, err
		}
	}
	return results, nil
}
