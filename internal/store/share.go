package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/zerolink-m/zerohome-go/internal/listquery"
	"github.com/zerolink-m/zerohome-go/internal/media/recording"
)

const (
	MaxShareBulk                         = 100
	MinShareTTL                    int64 = 60
	MaxShareTTL                    int64 = 3600
	ShareTTLCeiling                int64 = 31536000
	ErrShareNotFound               Error = "share not found"
	ErrShareDeviceNotFound         Error = "share device not found"
	ErrShareDeviceForbidden        Error = "share device is not owned by actor"
	ErrShareInvalidScope           Error = "invalid share scope"
	ErrShareCloudRecording         Error = "local recordings unavailable for cloud camera"
	ErrShareInvalidTTL             Error = "invalid share lifetime"
	ErrShareRecordingNotConfigured Error = "camera recording not configured"
	ErrShareRecordingNotFound      Error = "camera recording not found"
)

// Share is the persisted management projection. Tokens are never stored.
type Share struct {
	ID         int64   `json:"id"`
	UID        int64   `json:"uid"`
	Type       string  `json:"type"`
	DeviceType string  `json:"device_type"`
	DeviceID   int64   `json:"device_id"`
	Filename   *string `json:"filename"`
	AddedAt    int64   `json:"added_at"`
	UpdatedAt  int64   `json:"updated_at"`
}

type NewShare struct {
	Type       string
	DeviceType string
	DeviceID   int64
	Filename   *string
	TTL        int64
	TTLLimits  ShareTTLLimits
}

// ShareTTLLimits uses Python's baseline values for unspecified bounds.
type ShareTTLLimits struct{ Min, Max int64 }

func (l ShareTTLLimits) Resolve() (ShareTTLLimits, bool) {
	if l.Min == 0 {
		l.Min = MinShareTTL
	}
	if l.Max == 0 {
		l.Max = MaxShareTTL
	}
	return l, l.Min > 0 && l.Min <= l.Max && l.Max <= ShareTTLCeiling
}

const shareColumns = "id, uid, `type`, device_type, device_id, filename, added_at, updated_at"

// ShareSearchIntegerError identifies the invalid operand of a numeric search.
type ShareSearchIntegerError struct{ Value string }

func (ShareSearchIntegerError) Error() string { return "share search requires an integer" }

func shareVisibility(p Principal) (string, []any) {
	if p.Role == "admin" {
		return "1 = 1", nil
	}
	return "uid = ?", []any{p.UserID}
}

func (s Store) GetShares(ctx context.Context, p Principal, ids []int64) ([]Share, error) {
	if p.UserID <= 0 {
		return nil, ErrForbidden
	}
	if len(ids) == 0 || len(ids) > MaxShareBulk {
		return nil, ErrInvalidPage
	}
	if s.DB == nil {
		return nil, ErrNoDB
	}
	visible, args := shareVisibility(p)
	for _, id := range ids {
		args = append(args, id)
	}
	rows, err := readShares(ctx, s.DB, `SELECT `+shareColumns+` FROM sharings WHERE `+visible+` AND id IN (`+switchPlaceholders(len(ids))+`)`, args)
	if err != nil {
		return nil, err
	}
	byID := make(map[int64]Share, len(rows))
	for _, row := range rows {
		byID[row.ID] = row
	}
	out := make([]Share, 0, len(ids))
	for _, id := range ids {
		row, ok := byID[id]
		if !ok {
			return nil, ErrShareNotFound
		}
		out = append(out, row)
	}
	return out, nil
}

func (s Store) ListShares(ctx context.Context, p Principal, q RuntimeQuery) ([]Share, int, error) {
	if p.UserID <= 0 {
		return nil, 0, ErrForbidden
	}
	if q.Limit < 1 || q.Limit > listquery.MaxLimit || q.Offset < 0 {
		return nil, 0, ErrInvalidPage
	}
	visible, args := shareVisibility(p)
	where := ` FROM sharings WHERE ` + visible
	for _, term := range q.Search {
		column, numeric := shareColumn(term.Field)
		if column == "" {
			return nil, 0, ErrInvalidSearch
		}
		switch term.Method {
		case "equals", "exactly":
			var value any = term.Value
			if numeric {
				n, err := invitationSearchInteger(term.Value)
				if err != nil {
					return nil, 0, ShareSearchIntegerError{Value: term.Value}
				}
				value = n
			}
			where += " AND " + column + " = ?"
			args = append(args, value)
		case "include", "starts", "ends", "exclude":
			predicate, pattern := sessionLike(column, numeric, term.Method, term.Value)
			where += " AND " + predicate
			args = append(args, pattern)
		default:
			return nil, 0, ErrInvalidSearch
		}
	}
	order := make([]string, 0, len(q.Sort)+1)
	for _, term := range q.Sort {
		column, _ := shareColumn(term.Field)
		if column == "" {
			return nil, 0, ErrInvalidSort
		}
		direction := " ASC"
		if term.Desc {
			direction = " DESC"
		}
		order = append(order, column+direction)
	}
	order = append(order, "id ASC")
	if s.DB == nil {
		return nil, 0, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, 0, err
	}
	defer tx.Rollback()
	var total int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*)`+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	out, err := readShares(ctx, tx, `SELECT `+shareColumns+where+` ORDER BY `+strings.Join(order, ", ")+` LIMIT ? OFFSET ?`, append(args, q.Limit, q.Offset))
	if err != nil {
		return nil, 0, err
	}
	return out, total, tx.Commit()
}

func shareColumn(field string) (string, bool) {
	switch field {
	case "id", "uid", "device_id", "added_at", "updated_at":
		return field, true
	case "device_type":
		return field, false
	case "type":
		return "`type`", false
	default:
		return "", false
	}
}

func readShares(ctx context.Context, db connectionQuerier, query string, args []any) ([]Share, error) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Share{}
	for rows.Next() {
		var row Share
		if err := rows.Scan(&row.ID, &row.UID, &row.Type, &row.DeviceType, &row.DeviceID, &row.Filename, &row.AddedAt, &row.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// CreateShares checks current device ownership under a lock. All supplied rows
// commit together; partial callers submit each item as a separate transaction.
func (s Store) CreateShares(ctx context.Context, p Principal, inputs []NewShare, now int64) ([]Share, error) {
	if p.UserID <= 0 {
		return nil, ErrForbidden
	}
	if len(inputs) == 0 || len(inputs) > MaxShareBulk {
		return nil, ErrInvalidPage
	}
	if s.DB == nil {
		return nil, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	out := make([]Share, 0, len(inputs))
	for _, input := range inputs {
		if err := checkNewShare(ctx, tx, p, input, s.RecordingRoot); err != nil {
			return nil, err
		}
		result, err := tx.ExecContext(ctx, "INSERT INTO sharings (uid, `type`, device_type, device_id, filename, added_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
			p.UserID, input.Type, input.DeviceType, input.DeviceID, input.Filename, now, now)
		if err != nil {
			return nil, err
		}
		id, err := result.LastInsertId()
		if err != nil {
			return nil, err
		}
		if id <= 0 {
			return nil, Error("invalid inserted share ID")
		}
		out = append(out, Share{ID: id, UID: p.UserID, Type: input.Type, DeviceType: input.DeviceType, DeviceID: input.DeviceID, Filename: input.Filename, AddedAt: now, UpdatedAt: now})
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return out, nil
}

func checkNewShare(ctx context.Context, tx *sql.Tx, p Principal, input NewShare, recordingRoot string) error {
	var query string
	switch {
	case input.DeviceType == "cams" && input.Type == "record" && input.Filename != nil:
		query = "SELECT owner, connection_resource_id, record, record_type, record_metadata FROM cams WHERE id = ? FOR UPDATE"
	case input.DeviceType == "cams" && input.Type == "stream" && input.Filename == nil:
		query = "SELECT owner FROM cams WHERE id = ? FOR UPDATE"
	case input.DeviceType == "switches" && input.Type == "device_use" && input.Filename == nil:
		query = "SELECT owner FROM switches WHERE id = ? FOR UPDATE"
	default:
		return ErrShareInvalidScope
	}
	if input.DeviceID <= 0 || input.DeviceID > math.MaxInt32 {
		return ErrShareDeviceNotFound
	}
	var owner int64
	var resource, record sql.NullInt64
	var recordType sql.NullString
	var metadata []byte
	dest := []any{&owner}
	if input.Type == "record" {
		dest = append(dest, &resource, &record, &recordType, &metadata)
	}
	err := tx.QueryRowContext(ctx, query, input.DeviceID).Scan(dest...)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrShareDeviceNotFound
	}
	if err != nil {
		return err
	}
	if p.Role != "admin" && owner != p.UserID {
		return ErrShareDeviceForbidden
	}
	if resource.Valid {
		return ErrShareCloudRecording
	}
	l, valid := input.TTLLimits.Resolve()
	if !valid || input.TTL < l.Min || input.TTL > l.Max {
		return ErrShareInvalidTTL
	}
	if input.Type == "record" {
		return checkShareRecording(ctx, recordingRoot, input.DeviceID, *input.Filename, record.Int64, recordType.String, metadata)
	}
	return nil
}

func checkShareRecording(ctx context.Context, root string, cameraID int64, name string, enabled int64, kind string, raw []byte) error {
	if !recording.ValidID(name) || utf8.RuneCountInString(name) > 255 {
		return ErrShareRecordingNotFound
	}
	var meta struct {
		Local struct {
			Path string `json:"path"`
		} `json:"local"`
	}
	if enabled != 1 || kind != "local" || json.Unmarshal(raw, &meta) != nil || meta.Local.Path == "" {
		return ErrShareRecordingNotConfigured
	}
	if root == "" {
		return ErrShareRecordingNotConfigured
	}
	if !MatchesCameraRecordingDirectory(root, cameraID, meta.Local.Path) {
		return ErrShareRecordingNotFound
	}
	// Never examine caller-selected paths outside the recording root, or
	// follow symlinks in path components. Do not return path details.
	if _, err := recording.Read(ctx, root, meta.Local.Path, name); err != nil {
		return ErrShareRecordingNotFound
	}
	return nil
}

// RevokeShares deletes the live rows used by the Python share-token resolver.
// A missing or hidden ID rolls back the entire supplied batch.
func (s Store) RevokeShares(ctx context.Context, p Principal, ids []int64) error {
	if p.UserID <= 0 {
		return ErrForbidden
	}
	if len(ids) == 0 || len(ids) > MaxShareBulk {
		return ErrInvalidPage
	}
	if s.DB == nil {
		return ErrNoDB
	}
	unique := slices.Clone(ids)
	slices.Sort(unique)
	unique = slices.Compact(unique)
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	visible, args := shareVisibility(p)
	for _, id := range unique {
		args = append(args, id)
	}
	result, err := tx.ExecContext(ctx, `DELETE FROM sharings WHERE `+visible+` AND id IN (`+switchPlaceholders(len(unique))+`)`, args...)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != int64(len(unique)) {
		return ErrShareNotFound
	}
	return tx.Commit()
}
