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
const localOutletQuery = `SELECT sw.control_metadata FROM switches AS sw
 JOIN users AS u ON u.id = sw.owner
 WHERE sw.id = ? AND sw.enabled = 1 AND u.allow_tuya_local = 1
 AND CAST(sw.control_protocol AS BINARY) = 'tuya_local' AND CAST(sw.added_by AS BINARY) = 'user'
 AND sw.connection_id IS NULL AND sw.external_id IS NULL AND sw.external_switch_channel IS NULL
 AND sw.is_main = 0 AND sw.parent IS NULL
 AND NOT EXISTS (SELECT 1 FROM switches AS child WHERE child.parent = sw.id)`

// ReadTuyaLocalSwitchState is an explicit, read-only observation for an
// authenticated owner or admin. The caller must independently authorize and
// bind the transport to the device. It is not an HTTP refresh endpoint: item
// GET reads stored state, and POST /state is a command, not a query. This
// method neither persists the observation nor runs a synchronization worker.
func (s Store) ReadTuyaLocalSwitchState(ctx context.Context, p Principal, id int64, transport local.Transport) (int64, error) {
	if p.UserID <= 0 || p.Role != "user" && p.Role != "admin" {
		return 0, ErrForbidden
	}
	if id <= 0 || id > math.MaxInt32 {
		return 0, ErrSwitchNotFound
	}
	if transport.Exchange == nil {
		return 0, local.ErrScope
	}
	if s.DB == nil {
		return 0, ErrNoDB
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

	// Require the manual switch schema, not a permissive struct decode that
	// would ignore additional channel selectors. Older rows may omit version.
	var meta map[string]any
	if json.Unmarshal(raw, &meta) != nil || meta == nil {
		return 0, local.ErrMetadata
	}
	if _, present := meta["version"]; !present {
		meta["version"] = "3.3"
	}
	if _, ok := manualTuyaMetadata("tuya_local", meta); !ok {
		return 0, local.ErrMetadata
	}
	outlet := local.Metadata{
		DeviceID: meta["device_id"].(string), IP: meta["ip"].(string),
		LocalKey: meta["local_key"].(string), Version: meta["version"].(string),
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
