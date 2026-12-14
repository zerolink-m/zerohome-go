package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"strings"

	"github.com/zerolink-m/zerohome-go/internal/listquery"
)

const (
	ErrSwitchNotFound Error = "switch not found"
	MaxSwitchBulk           = 100
)

// SwitchMetadata is the read projection, not the database row. Notify and
// ControlMetadata are populated only by the owner/admin SQL projection.
type SwitchMetadata struct {
	ID              int64            `json:"id"`
	Owner           int64            `json:"owner"`
	Name            string           `json:"name"`
	Enabled         int64            `json:"enabled"`
	Notify          *int64           `json:"notify,omitempty"`
	ControlProtocol *string          `json:"control_protocol"`
	ControlMetadata json.RawMessage  `json:"control_metadata,omitempty"`
	State           int64            `json:"state"`
	StateUpdatedAt  int64            `json:"state_updated_at"`
	LastUsed        *int64           `json:"last_used"`
	LastUsedBy      *int64           `json:"last_used_by"`
	UpdatedAt       int64            `json:"updated_at"`
	AddedAt         int64            `json:"added_at"`
	Children        []SwitchMetadata `json:"children"`

	isMain int64
	parent *int64
}

// Availability is separate from sharing: even an owner/admin cannot read an
// unavailable Ufanet switch. Only a matching open-capable SKUD resource counts.
const switchAvailability = `(sw.control_protocol IS NULL OR sw.control_protocol <> 'ufanet-smart-home' OR EXISTS (
	SELECT 1 FROM connection_resources AS cr JOIN connections AS c ON c.id = cr.connection_id
	WHERE cr.connection_id = sw.connection_id AND cr.external_id = sw.external_id
	AND cr.resource_type = 'skud' AND cr.available = 1 AND c.enabled = 1
	AND JSON_TYPE(JSON_EXTRACT(cr.capabilities, '$.open')) = 'BOOLEAN'
	AND JSON_UNQUOTE(JSON_EXTRACT(cr.capabilities, '$.open')) = 'true'
))`

// Unlike direct invitations, connection invitations use ID alone. A connection
// grant applies only to its owner's automatically materialized switches.
func switchVisibility(p Principal) (string, []any) {
	if p.Role == "admin" {
		return switchAvailability, nil
	}
	return switchAvailability + ` AND (sw.owner = ? OR (sw.enabled = 1 AND (
		EXISTS (SELECT 1 FROM invitations AS i JOIN users AS u ON ` + directRecipientMatch + `
			WHERE i.device_type = 'switches' AND i.device_id = sw.id AND i.status = 'accepted' AND u.id = ?)
		OR (sw.added_by = 'auto' AND EXISTS (SELECT 1 FROM connections AS c
			JOIN invitations AS i ON i.device_type = 'connections' AND i.device_id = c.id
			WHERE c.id = sw.connection_id AND c.uid = sw.owner AND c.enabled = 1
			AND i.status = 'accepted' AND i.recipient_id = ?))
	)))`, []any{p.UserID, p.UserID, p.UserID}
}

func switchProjection(p Principal) (string, []any) {
	private := `sw.notify, sw.control_metadata`
	var args []any
	if p.Role != "admin" {
		private = `CASE WHEN sw.owner = ? THEN sw.notify END, CASE WHEN sw.owner = ? THEN sw.control_metadata END`
		args = []any{p.UserID, p.UserID}
	}
	return `SELECT sw.id, sw.owner, sw.name, sw.enabled, ` + private + `, sw.control_protocol,
		sw.state, sw.state_updated_at, sw.last_used, sw.last_used_by, sw.updated_at, sw.added_at, sw.is_main, sw.parent FROM switches AS sw WHERE `, args
}

func switchListSQL(q RuntimeQuery) (search, order string, args []any, err error) {
	var ordering []string
	hasID := false
	for _, term := range q.Sort {
		if _, ok := listquery.SwitchColumn(term.Field); !ok {
			return "", "", nil, ErrInvalidSort
		}
		direction := " ASC"
		if term.Desc {
			direction = " DESC"
		}
		ordering = append(ordering, "sw."+term.Field+direction)
		hasID = hasID || term.Field == "id"
	}
	// The upstream order among ties is unspecified; stabilize page boundaries.
	if !hasID {
		ordering = append(ordering, "sw.id ASC")
	}
	for _, term := range q.Search {
		numeric, ok := listquery.SwitchColumn(term.Field)
		if !ok || term.Value == "" {
			return "", "", nil, ErrInvalidSearch
		}
		column := "sw." + term.Field
		var condition string
		var value any = term.Value
		switch term.Method {
		case "equals", "exactly":
			if numeric {
				value, ok = term.Integer()
				if !ok {
					return "", "", nil, ErrInvalidSearch
				}
			}
			condition = column + " = ?"
		case "include", "starts", "ends", "exclude":
			// Python casts every LIKE operand to String, including nullable columns.
			condition, value = sessionLike(column, true, term.Method, term.Value)
		default:
			return "", "", nil, ErrInvalidSearch
		}
		search += " AND " + condition
		args = append(args, value)
	}
	return search, " ORDER BY " + strings.Join(ordering, ", "), args, nil
}

// ListSwitches counts and pages visible roots, then attaches one level of
// independently visible children in the same read-only snapshot.
func (s Store) ListSwitches(ctx context.Context, p Principal, q RuntimeQuery) ([]SwitchMetadata, int, error) {
	if p.UserID <= 0 {
		return nil, 0, ErrForbidden
	}
	if q.Limit < 1 || q.Limit > listquery.MaxLimit || q.Offset < 0 {
		return nil, 0, ErrInvalidPage
	}
	search, order, searchArgs, err := switchListSQL(q)
	if err != nil {
		return nil, 0, err
	}
	if s.DB == nil {
		return nil, 0, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, 0, err
	}
	defer tx.Rollback()
	visible, visibilityArgs := switchVisibility(p)
	where := visible + ` AND sw.parent IS NULL` + search
	args := append(visibilityArgs, searchArgs...)
	var total int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM switches AS sw WHERE `+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	rows := []SwitchMetadata{}
	if q.Offset < total {
		projection, projArgs := switchProjection(p)
		params := append(projArgs, args...)
		rows, err = readSwitchRows(ctx, tx, projection+where+order+` LIMIT ? OFFSET ?`, append(params, q.Limit, q.Offset))
		if err != nil {
			return nil, 0, err
		}
		if err := fillSwitchChildren(ctx, tx, p, rows); err != nil {
			return nil, 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, 0, err
	}
	return rows, total, nil
}

// CheckSwitchDiscovery checks item visibility without projecting control data or children.
func (s Store) CheckSwitchDiscovery(ctx context.Context, p Principal, id int64) error {
	if p.UserID <= 0 {
		return ErrForbidden
	}
	if s.DB == nil {
		return ErrNoDB
	}
	visible, args := switchVisibility(p)
	var one int
	err := s.DB.QueryRowContext(ctx, `SELECT 1 FROM switches AS sw WHERE `+visible+` AND sw.id = ?`, append(args, id)...).Scan(&one)
	if err == sql.ErrNoRows {
		return ErrSwitchNotFound
	}
	return err
}

// GetSwitches reads every requested switch in input order or returns a single
// not-found error, without distinguishing missing from inaccessible IDs.
func (s Store) GetSwitches(ctx context.Context, p Principal, ids []int64) ([]SwitchMetadata, error) {
	if p.UserID <= 0 {
		return nil, ErrForbidden
	}
	if len(ids) == 0 || len(ids) > MaxSwitchBulk {
		return nil, ErrInvalidPage
	}
	if s.DB == nil {
		return nil, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	proj, projArgs := switchProjection(p)
	visible, visibleArgs := switchVisibility(p)
	args := append(projArgs, visibleArgs...)
	for _, id := range ids {
		args = append(args, id)
	}
	rows, err := readSwitchRows(ctx, tx, proj+visible+` AND sw.id IN (`+switchPlaceholders(len(ids))+`)`, args)
	if err != nil {
		return nil, err
	}
	if len(rows) != len(ids) {
		return nil, ErrSwitchNotFound
	}
	if err := fillSwitchChildren(ctx, tx, p, rows); err != nil {
		return nil, err
	}
	byID := make(map[int64]SwitchMetadata, len(rows))
	for _, row := range rows {
		byID[row.ID] = row
	}
	out := make([]SwitchMetadata, 0, len(ids))
	for _, id := range ids {
		out = append(out, byID[id])
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return out, nil
}

func switchPlaceholders(n int) string { return "?" + strings.Repeat(", ?", n-1) }

func fillSwitchChildren(ctx context.Context, tx *sql.Tx, p Principal, parents []SwitchMetadata) error {
	proj, projArgs := switchProjection(p)
	visible, visibleArgs := switchVisibility(p)
	args := append(projArgs, visibleArgs...)
	index := make(map[int64]int)
	for i := range parents {
		if parents[i].isMain == 1 {
			parents[i].Children = []SwitchMetadata{}
			index[parents[i].ID] = i
			args = append(args, parents[i].ID)
		}
	}
	if len(index) == 0 {
		return nil
	}
	children, err := readSwitchRows(ctx, tx, proj+visible+` AND sw.parent IN (`+switchPlaceholders(len(index))+`) ORDER BY sw.id ASC`, args)
	if err != nil {
		return err
	}
	for _, child := range children {
		if child.parent != nil {
			if i, ok := index[*child.parent]; ok {
				parents[i].Children = append(parents[i].Children, child)
			}
		}
	}
	return nil
}

func readSwitchRows(ctx context.Context, tx *sql.Tx, query string, args []any) ([]SwitchMetadata, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []SwitchMetadata{}
	for rows.Next() {
		var row SwitchMetadata
		var raw []byte
		if err := rows.Scan(&row.ID, &row.Owner, &row.Name, &row.Enabled, &row.Notify, &raw, &row.ControlProtocol,
			&row.State, &row.StateUpdatedAt, &row.LastUsed, &row.LastUsedBy, &row.UpdatedAt, &row.AddedAt, &row.isMain, &row.parent); err != nil {
			return nil, err
		}
		if row.Notify != nil {
			if raw == nil {
				raw = []byte("null")
			}
			raw = bytes.TrimSpace(raw)
			if !json.Valid(raw) || (raw[0] != '{' && !bytes.Equal(raw, []byte("null"))) {
				return nil, Error("invalid stored switch metadata")
			}
			row.ControlMetadata = raw
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// ReadSharedSwitch requires prior CheckShareAccess for this exact device_use
// scope. Unlike session reads, the grant covers only the row, regardless of
// enabled/provider availability, and never grants children or usage history.
func (s Store) ReadSharedSwitch(ctx context.Context, id int64) (SwitchMetadata, error) {
	var row SwitchMetadata
	if s.DB == nil {
		return row, ErrNoDB
	}
	err := s.DB.QueryRowContext(ctx, `SELECT id, owner, name, enabled, control_protocol, state, state_updated_at, updated_at, added_at FROM switches WHERE id = ?`, id).Scan(
		&row.ID, &row.Owner, &row.Name, &row.Enabled, &row.ControlProtocol, &row.State, &row.StateUpdatedAt, &row.UpdatedAt, &row.AddedAt)
	if err == sql.ErrNoRows {
		return row, ErrSwitchNotFound
	}
	return row, err
}
