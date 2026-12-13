package store

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
)

const (
	ErrFavoriteDeviceUnavailable Error = "favorite device unavailable"
	ErrFavoriteOrderUnavailable  Error = "favorite order entry unavailable"
	ErrFavoriteNotFound          Error = "favorite not found"
	ErrTileUnavailable           Error = "tile unavailable or in a different area"
	MaxPersonalizationItems            = 1000
)

type Favorite struct {
	ID         int64  `json:"id"`
	DeviceType string `json:"device_type"`
	DeviceID   int64  `json:"device_id"`
	Position   int    `json:"position"`
	AddedAt    int64  `json:"added_at"`
}

type TileLayout struct {
	Home        []string `json:"home"`
	Cams        []string `json:"cams"`
	Switches    []string `json:"switches"`
	Connections []string `json:"connections"`
}

// personalizationVisibility selects IDs only. In particular switch visibility
// here does not apply the switch list's main-switch filter: channels are valid.
func personalizationVisibility(p Principal, area string) (string, []any) {
	switch area {
	case "cams":
		where, args := cameraVisibility(p)
		return `SELECT cam.id` + where, args
	case "switches":
		where, args := switchVisibility(p)
		return `SELECT sw.id FROM switches AS sw WHERE ` + where, args
	case "connections":
		const base = `SELECT c.id FROM connections AS c WHERE `
		if p.Role == "admin" {
			return base + `1 = 1`, nil
		}
		return base + `(c.uid = ? OR (c.enabled = 1 AND EXISTS (
			SELECT 1 FROM invitations AS i WHERE i.device_type = 'connections'
			AND i.device_id = c.id AND i.status = 'accepted' AND i.recipient_id = ?)))`, []any{p.UserID, p.UserID}
	}
	return "", nil
}

// A fresh snapshot, established after locking the caller's user row for writes,
// gives a consistent view of preferences and grants and serializes that user's
// writes even when requests arrive on different API nodes.
func (s Store) personalizationTx(ctx context.Context, p Principal, write bool) (*sql.Tx, error) {
	if p.UserID <= 0 {
		return nil, ErrForbidden
	}
	if s.DB == nil {
		return nil, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: !write})
	if err != nil {
		return nil, err
	}
	if write {
		var id int64
		if err := tx.QueryRowContext(ctx, `SELECT id FROM users WHERE id = ? FOR UPDATE`, p.UserID).Scan(&id); err != nil {
			_ = tx.Rollback()
			if errors.Is(err, sql.ErrNoRows) {
				return nil, ErrUserNotFound
			}
			return nil, err
		}
	}
	return tx, nil
}

const favoriteColumns = `f.id, f.device_type, f.device_id, f.position, f.added_at`

func favoriteVisibleSQL(p Principal) (string, []any) {
	cams, camArgs := personalizationVisibility(p, "cams")
	switches, switchArgs := personalizationVisibility(p, "switches")
	return `((f.device_type = 'cams' AND f.device_id IN (` + cams + `)) OR
		(f.device_type = 'switches' AND f.device_id IN (` + switches + `)))`, append(camArgs, switchArgs...)
}

func (s Store) ListFavorites(ctx context.Context, p Principal) ([]Favorite, error) {
	if p.UserID <= 0 {
		return nil, ErrForbidden
	}
	if s.DB == nil {
		return nil, ErrNoDB
	}
	visible, args := favoriteVisibleSQL(p)
	rows, err := s.DB.QueryContext(ctx, `SELECT `+favoriteColumns+` FROM favorites AS f
		WHERE f.user_id = ? AND `+visible+` ORDER BY f.position, f.id`, append([]any{p.UserID}, args...)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Favorite{}
	for rows.Next() {
		var f Favorite
		if err := rows.Scan(&f.ID, &f.DeviceType, &f.DeviceID, &f.Position, &f.AddedAt); err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// AddFavorite checks current device visibility even for an idempotent retry.
func (s Store) AddFavorite(ctx context.Context, p Principal, deviceType string, deviceID, addedAt int64) (Favorite, bool, error) {
	f := Favorite{DeviceType: deviceType, DeviceID: deviceID, AddedAt: addedAt}
	if (deviceType != "cams" && deviceType != "switches") || deviceID <= 0 || deviceID > math.MaxInt32 {
		return Favorite{}, false, ErrFavoriteDeviceUnavailable
	}
	tx, err := s.personalizationTx(ctx, p, true)
	if err != nil {
		return Favorite{}, false, err
	}
	defer tx.Rollback()
	visible, args := personalizationVisibility(p, deviceType)
	query := `SELECT id FROM (` + visible + `) AS visible WHERE id = ?`
	if deviceType == "switches" {
		// Lock the current switch row through the insert, so a concurrent
		// single DELETE cannot leave a new polymorphic reference behind.
		query = visible + ` AND sw.id = ? FOR SHARE`
	}
	var visibleID int64
	err = tx.QueryRowContext(ctx, query, append(args, deviceID)...).Scan(&visibleID)
	if errors.Is(err, sql.ErrNoRows) {
		return Favorite{}, false, ErrFavoriteDeviceUnavailable
	}
	if err != nil {
		return Favorite{}, false, err
	}
	err = tx.QueryRowContext(ctx, `SELECT `+favoriteColumns+` FROM favorites AS f
		WHERE f.user_id = ? AND f.device_type = ? AND f.device_id = ?`, p.UserID, deviceType, deviceID).
		Scan(&f.ID, &f.DeviceType, &f.DeviceID, &f.Position, &f.AddedAt)
	if err == nil {
		return f, false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Favorite{}, false, err
	}
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(position), 0) + 1 FROM favorites WHERE user_id = ?`, p.UserID).Scan(&f.Position); err != nil {
		return Favorite{}, false, err
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO favorites (user_id, device_type, device_id, position, added_at) VALUES (?, ?, ?, ?, ?)`,
		p.UserID, f.DeviceType, f.DeviceID, f.Position, f.AddedAt)
	if err != nil {
		return Favorite{}, false, err
	}
	f.ID, err = result.LastInsertId()
	if err != nil {
		return Favorite{}, false, err
	}
	return f, true, tx.Commit()
}

type orderedFavorite struct {
	Favorite
	visible bool
}

func favoriteOrderRows(ctx context.Context, tx *sql.Tx, p Principal) ([]orderedFavorite, error) {
	visible, args := favoriteVisibleSQL(p)
	rows, err := tx.QueryContext(ctx, `SELECT `+favoriteColumns+`, `+visible+` FROM favorites AS f
		WHERE f.user_id = ? ORDER BY f.position, f.id`, append(args, p.UserID)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var favorites []orderedFavorite
	for rows.Next() {
		var f orderedFavorite
		if err := rows.Scan(&f.ID, &f.DeviceType, &f.DeviceID, &f.Position, &f.AddedAt, &f.visible); err != nil {
			return nil, err
		}
		favorites = append(favorites, f)
	}
	return favorites, rows.Err()
}

func (s Store) OrderFavorites(ctx context.Context, p Principal, ids []int64) ([]Favorite, error) {
	tx, err := s.personalizationTx(ctx, p, true)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	rows, err := favoriteOrderRows(ctx, tx, p)
	if err != nil {
		return nil, err
	}
	visible := make(map[int64]orderedFavorite, len(rows))
	for _, f := range rows {
		if f.visible {
			visible[f.ID] = f
		}
	}
	requested := make(map[int64]bool, len(ids))
	ordered := make([]orderedFavorite, 0, len(rows))
	for _, id := range ids {
		f, ok := visible[id]
		if !ok || requested[id] {
			return nil, ErrFavoriteOrderUnavailable
		}
		requested[id] = true
		ordered = append(ordered, f)
	}
	for _, f := range rows {
		if !requested[f.ID] {
			ordered = append(ordered, f)
		}
	}
	out := make([]Favorite, 0, len(visible))
	for i, f := range ordered {
		if f.Position != i+1 {
			f.Position = i + 1
			if _, err := tx.ExecContext(ctx, `UPDATE favorites SET position = ? WHERE user_id = ? AND id = ?`, f.Position, p.UserID, f.ID); err != nil {
				return nil, err
			}
		}
		if f.visible {
			out = append(out, f.Favorite)
		}
	}
	return out, tx.Commit()
}

// DeleteFavorite is owner-scoped but deliberately permits deleting a hidden entry.
func (s Store) DeleteFavorite(ctx context.Context, p Principal, id int64) error {
	tx, err := s.personalizationTx(ctx, p, true)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `DELETE FROM favorites WHERE user_id = ? AND id = ?`, p.UserID, id)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil {
		return err
	} else if n == 0 {
		return ErrFavoriteNotFound
	}
	return tx.Commit()
}

func tilePrefix(area string) string {
	switch area {
	case "cams":
		return "cam:"
	case "switches":
		return "switch:"
	case "connections":
		return "connection:"
	}
	return ""
}

func personalizationTileID(prefix, key string) (int64, bool) {
	raw, ok := strings.CutPrefix(key, prefix)
	if !ok || len(raw) > 10 {
		return 0, false
	}
	id, err := strconv.ParseInt(raw, 10, 32)
	return id, err == nil && id > 0 && raw == strconv.FormatInt(id, 10)
}

func allowedPersonalizationTiles(ctx context.Context, tx *sql.Tx, p Principal, area string, keys []string, write bool) (map[string]bool, error) {
	allowed := make(map[string]bool)
	if area == "home" {
		for _, key := range keys {
			if key == "cams" || key == "switches" || key == "connections" {
				allowed[key] = true
			}
		}
		return allowed, nil
	}
	prefix := tilePrefix(area)
	if prefix == "" {
		return nil, ErrTileUnavailable
	}
	ids := make([]any, 0, len(keys))
	seen := make(map[int64]bool, len(keys))
	for _, key := range keys {
		if id, ok := personalizationTileID(prefix, key); ok && !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	for chunk := range slices.Chunk(ids, MaxPersonalizationItems) {
		visible, args := personalizationVisibility(p, area)
		in := ` IN (` + switchPlaceholders(len(chunk)) + `)`
		query := `SELECT id FROM (` + visible + `) AS visible WHERE id` + in
		if write && area == "switches" {
			query = visible + ` AND sw.id` + in + ` FOR SHARE`
		}
		if err := readAllowedPersonalizationTiles(ctx, tx, query, append(args, chunk...), prefix, allowed); err != nil {
			return nil, err
		}
	}
	return allowed, nil
}

func readAllowedPersonalizationTiles(ctx context.Context, tx *sql.Tx, query string, args []any, prefix string, allowed map[string]bool) error {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return err
		}
		allowed[prefix+strconv.FormatInt(id, 10)] = true
	}
	return rows.Err()
}

type personalTile struct {
	area, key string
	position  int
}

func readPersonalTiles(ctx context.Context, tx *sql.Tx, uid int64, area string) ([]personalTile, error) {
	query := `SELECT area, tile_key, position FROM user_tile_layout WHERE user_id = ?`
	args := []any{uid}
	if area != "" {
		query += ` AND area = ?`
		args = append(args, area)
	}
	rows, err := tx.QueryContext(ctx, query+` ORDER BY position, tile_key`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tiles []personalTile
	for rows.Next() {
		var tile personalTile
		if err := rows.Scan(&tile.area, &tile.key, &tile.position); err != nil {
			return nil, err
		}
		tiles = append(tiles, tile)
	}
	return tiles, rows.Err()
}

func (s Store) GetTileLayout(ctx context.Context, p Principal) (TileLayout, error) {
	tx, err := s.personalizationTx(ctx, p, false)
	if err != nil {
		return TileLayout{}, err
	}
	defer tx.Rollback()
	rows, err := readPersonalTiles(ctx, tx, p.UserID, "")
	if err != nil {
		return TileLayout{}, err
	}
	byArea := make(map[string][]string)
	for _, row := range rows {
		byArea[row.area] = append(byArea[row.area], row.key)
	}
	var layout TileLayout
	for area, dst := range map[string]*[]string{"home": &layout.Home, "cams": &layout.Cams, "switches": &layout.Switches, "connections": &layout.Connections} {
		allowed, err := allowedPersonalizationTiles(ctx, tx, p, area, byArea[area], false)
		if err != nil {
			return TileLayout{}, err
		}
		*dst = []string{}
		for _, key := range byArea[area] {
			if allowed[key] {
				*dst = append(*dst, key)
			}
		}
	}
	return layout, tx.Commit()
}

func (s Store) PutTileLayout(ctx context.Context, p Principal, area string, keys []string) error {
	if area != "home" && tilePrefix(area) == "" {
		return ErrTileUnavailable
	}
	tx, err := s.personalizationTx(ctx, p, true)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if len(keys) == 0 {
		if _, err := tx.ExecContext(ctx, `DELETE FROM user_tile_layout WHERE user_id = ? AND area = ?`, p.UserID, area); err != nil {
			return err
		}
		return tx.Commit()
	}
	rows, err := readPersonalTiles(ctx, tx, p.UserID, area)
	if err != nil {
		return err
	}
	candidates := append(make([]string, 0, len(keys)+len(rows)), keys...)
	for _, row := range rows {
		candidates = append(candidates, row.key)
	}
	allowed, err := allowedPersonalizationTiles(ctx, tx, p, area, candidates, true)
	if err != nil {
		return err
	}
	requested := make(map[string]bool, len(keys))
	for _, key := range keys {
		if !allowed[key] || requested[key] {
			return ErrTileUnavailable
		}
		requested[key] = true
	}
	hiddenPositions := make(map[int]bool)
	entries := make(map[string]int, len(rows))
	for _, row := range rows {
		entries[row.key] = row.position
		if !allowed[row.key] {
			hiddenPositions[row.position] = true
		} else if !requested[row.key] {
			if _, err := tx.ExecContext(ctx, `DELETE FROM user_tile_layout WHERE user_id = ? AND area = ? AND tile_key = ?`, p.UserID, area, row.key); err != nil {
				return err
			}
		}
	}
	position := 1
	for _, key := range keys {
		for hiddenPositions[position] {
			position++
		}
		if old, exists := entries[key]; !exists {
			_, err = tx.ExecContext(ctx, `INSERT INTO user_tile_layout (user_id, area, tile_key, position) VALUES (?, ?, ?, ?)`, p.UserID, area, key, position)
		} else if old != position {
			_, err = tx.ExecContext(ctx, `UPDATE user_tile_layout SET position = ? WHERE user_id = ? AND area = ? AND tile_key = ?`, position, p.UserID, area, key)
		}
		if err != nil {
			return err
		}
		position++
	}
	return tx.Commit()
}
