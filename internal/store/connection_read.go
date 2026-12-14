package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/url"
	"strings"

	"github.com/zerolink-m/cursedapi-go/filtering"
	"github.com/zerolink-m/zerohome-go/internal/listquery"
)

const (
	ErrConnectionNotFound Error = "connection not found"
	MaxConnectionBulk           = 50
)

// ConnectionMetadata is the persisted read view, never the credentials record.
type ConnectionMetadata struct {
	ID            int64                      `json:"id"`
	UID           int64                      `json:"uid"`
	Provider      string                     `json:"provider"`
	Name          string                     `json:"name"`
	Meta          map[string]json.RawMessage `json:"meta"`
	Enabled       int64                      `json:"enabled"`
	Status        string                     `json:"status"`
	LastCheckedAt *int64                     `json:"last_checked_at"`
	LastSyncedAt  *int64                     `json:"last_synced_at"`
	LastSyncError *string                    `json:"last_sync_error"`
	AddedAt       int64                      `json:"added_at"`
	UpdatedAt     int64                      `json:"updated_at"`
}

// ForPrincipal also protects responses from repositories other than Store.
func (c ConnectionMetadata) ForPrincipal(p Principal) ConnectionMetadata {
	meta := make(map[string]json.RawMessage)
	if p.Role != "admin" && c.UID != p.UserID {
		c.LastSyncError = nil
	} else {
		var keys []string
		switch c.Provider {
		case "tuya_cloud":
			keys = []string{"access_id", "endpoint", "tuya_uid"}
		case "ufanet-smart-home":
			keys = []string{"contract"}
		}
		for _, key := range keys {
			// Missing identifiers are null in the Python read model.
			meta[key] = c.Meta[key]
		}
	}
	c.Meta = meta
	return c
}

var connectionFilterFields = map[string]filtering.FilterField{
	"id":         {Type: "int", Operators: []string{"==", "!=", "IN", "NOT IN"}},
	"provider":   {Type: "string", Operators: []string{"==", "!=", "IN", "NOT IN"}},
	"name":       {Type: "string", Operators: []string{"==", "!=", "CONTAINS", "STARTS_WITH", "ENDS_WITH"}},
	"enabled":    {Type: "int", Operators: []string{"==", "!="}},
	"added_at":   {Type: "int", Operators: []string{"==", "!=", "<", "<=", ">", ">=", "BETWEEN"}},
	"updated_at": {Type: "int", Operators: []string{"==", "!=", "<", "<=", ">", ">=", "BETWEEN"}},
}

// ConnectionFilter can only be constructed with the public filter field set.
type ConnectionFilter struct{ query filtering.Query }

func ParseConnectionFilter(values []string) (*ConnectionFilter, error) {
	q, err := filtering.Parse("1.2", url.Values{"filter": values}, filtering.Config{FilterFields: connectionFilterFields})
	if err != nil {
		return nil, err
	}
	return &ConnectionFilter{query: q}, nil
}

func (f *ConnectionFilter) Echo() any { return f.query.Settings(0)["filter"] }

func connectionVisibility(p Principal) (string, []any) {
	if p.Role == "admin" {
		return "1 = 1", nil
	}
	return `(c.uid = ? OR (c.enabled = 1 AND EXISTS (
		SELECT 1 FROM invitations AS i WHERE i.device_type = 'connections'
		AND i.device_id = c.id AND i.status = 'accepted' AND i.recipient_id = ?
	)))`, []any{p.UserID, p.UserID}
}

func connectionProjection(p Principal) (string, []any) {
	const public = `SELECT c.id, c.uid, c.provider, c.name, c.enabled, c.status, c.last_checked_at,
		c.last_synced_at, c.added_at, c.updated_at, `
	if p.Role == "admin" {
		return public + `c.meta, c.last_sync_error`, nil
	}
	return public + `CASE WHEN c.uid = ? THEN c.meta END, CASE WHEN c.uid = ? THEN c.last_sync_error END`, []any{p.UserID, p.UserID}
}

const connectionFrom = ` FROM connections AS c WHERE `

type connectionQuerier interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// CheckConnectionDiscovery checks detail visibility without reading provider metadata.
func (s Store) CheckConnectionDiscovery(ctx context.Context, p Principal, id int64) error {
	if p.UserID <= 0 {
		return ErrForbidden
	}
	if s.DB == nil {
		return ErrNoDB
	}
	visible, args := connectionVisibility(p)
	var one int
	err := s.DB.QueryRowContext(ctx, `SELECT 1`+connectionFrom+visible+` AND c.id = ?`, append(args, id)...).Scan(&one)
	if err == sql.ErrNoRows {
		return ErrConnectionNotFound
	}
	return err
}

func (s Store) GetConnections(ctx context.Context, p Principal, ids []int64) ([]ConnectionMetadata, error) {
	if p.UserID <= 0 {
		return nil, ErrForbidden
	}
	if len(ids) == 0 || len(ids) > MaxConnectionBulk {
		return nil, ErrInvalidPage
	}
	if s.DB == nil {
		return nil, ErrNoDB
	}
	return getConnections(ctx, s.DB, p, ids)
}

func getConnections(ctx context.Context, db connectionQuerier, p Principal, ids []int64) ([]ConnectionMetadata, error) {
	projection, args := connectionProjection(p)
	visible, visibleArgs := connectionVisibility(p)
	args = append(args, visibleArgs...)
	for _, id := range ids {
		args = append(args, id)
	}
	placeholders := "?" + strings.Repeat(", ?", len(ids)-1)
	rows, err := readConnections(ctx, db, p, projection+connectionFrom+visible+` AND c.id IN (`+placeholders+`)`, args)
	if err != nil {
		return nil, err
	}
	byID := make(map[int64]ConnectionMetadata, len(rows))
	for _, row := range rows {
		byID[row.ID] = row
	}
	ordered := make([]ConnectionMetadata, 0, len(ids))
	for _, id := range ids {
		row, ok := byID[id]
		if !ok {
			return nil, ErrConnectionNotFound
		}
		ordered = append(ordered, row)
	}
	return ordered, nil
}

func (s Store) ListConnections(ctx context.Context, p Principal, q RuntimeQuery, filter *ConnectionFilter) ([]ConnectionMetadata, int, error) {
	if p.UserID <= 0 {
		return nil, 0, ErrForbidden
	}
	if q.Limit < 1 || q.Limit > listquery.MaxLimit || q.Offset < 0 {
		return nil, 0, ErrInvalidPage
	}
	search, order, searchArgs, err := connectionListSQL(q)
	if err != nil {
		return nil, 0, err
	}
	if s.DB == nil {
		return nil, 0, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, 0, err
	}
	defer tx.Rollback()
	visible, args := connectionVisibility(p)
	where := connectionFrom + visible + search
	args = append(args, searchArgs...)
	var total int
	out := []ConnectionMetadata{}
	if filter != nil {
		ids, n, err := connectionFilteredPage(ctx, tx, q, filter, where+order, args)
		if err != nil {
			return nil, 0, err
		}
		total = n
		if len(ids) != 0 {
			out, err = getConnections(ctx, tx, p, ids)
			if err != nil {
				return nil, 0, err
			}
		}
	} else {
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*)`+where, args...).Scan(&total); err != nil {
			return nil, 0, err
		}
		if q.Offset < total {
			projection, projectionArgs := connectionProjection(p)
			params := append(projectionArgs, args...)
			out, err = readConnections(ctx, tx, p, projection+where+order+` LIMIT ? OFFSET ?`, append(params, q.Limit, q.Offset))
			if err != nil {
				return nil, 0, err
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, 0, err
	}
	return out, total, nil
}

// cursedapi-go evaluates advanced filters in Go. Stream just the six public
// operands from the scoped, searched, ordered query; fetch only the matching
// page's metadata in the same snapshot. Filter strings are case-sensitive,
// unlike simple search which keeps the column's native collation.
func connectionFilteredPage(ctx context.Context, tx *sql.Tx, q RuntimeQuery, f *ConnectionFilter, suffix string, args []any) ([]int64, int, error) {
	rows, err := tx.QueryContext(ctx, `SELECT c.id, c.provider, c.name, c.enabled, c.added_at, c.updated_at`+suffix, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	ids := make([]int64, 0, q.Limit)
	values := make(map[string]any, 6)
	var total int
	for rows.Next() {
		var c ConnectionMetadata
		if err := rows.Scan(&c.ID, &c.Provider, &c.Name, &c.Enabled, &c.AddedAt, &c.UpdatedAt); err != nil {
			return nil, 0, err
		}
		values["id"], values["provider"], values["name"] = c.ID, c.Provider, c.Name
		values["enabled"], values["added_at"], values["updated_at"] = c.Enabled, c.AddedAt, c.UpdatedAt
		if f.query.Match(values) {
			if total >= q.Offset && len(ids) < q.Limit {
				ids = append(ids, c.ID)
			}
			total++
		}
	}
	return ids, total, rows.Err()
}

func readConnections(ctx context.Context, db connectionQuerier, p Principal, query string, args []any) ([]ConnectionMetadata, error) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []ConnectionMetadata{}
	for rows.Next() {
		var c ConnectionMetadata
		var raw []byte
		if err := rows.Scan(&c.ID, &c.UID, &c.Provider, &c.Name, &c.Enabled, &c.Status, &c.LastCheckedAt,
			&c.LastSyncedAt, &c.AddedAt, &c.UpdatedAt, &raw, &c.LastSyncError); err != nil {
			return nil, err
		}
		if (p.Role == "admin" || c.UID == p.UserID) && len(raw) != 0 {
			if err := json.Unmarshal(raw, &c.Meta); err != nil {
				return nil, Error("invalid stored connection metadata")
			}
		}
		out = append(out, c.ForPrincipal(p))
	}
	return out, rows.Err()
}

func connectionListSQL(q RuntimeQuery) (search, order string, args []any, err error) {
	var ordering []string
	for _, term := range q.Sort {
		if _, ok := connectionFilterFields[term.Field]; !ok {
			return "", "", nil, ErrInvalidSort
		}
		direction := " ASC"
		if term.Desc {
			direction = " DESC"
		}
		ordering = append(ordering, "c."+term.Field+direction)
	}
	ordering = append(ordering, "c.id ASC")
	for _, term := range q.Search {
		field, ok := connectionFilterFields[term.Field]
		if !ok || term.Value == "" {
			return "", "", nil, ErrInvalidSearch
		}
		column := "c." + term.Field
		var condition string
		var value any = term.Value
		switch term.Method {
		case "equals", "exactly":
			if field.Type == "int" {
				value, ok = term.Integer()
				if !ok {
					return "", "", nil, ErrInvalidSearch
				}
			}
			condition = column + " = ?"
		case "include", "starts", "ends", "exclude":
			condition, value = sessionLike(column, field.Type == "int", term.Method, term.Value)
		default:
			return "", "", nil, ErrInvalidSearch
		}
		search += " AND " + condition
		args = append(args, value)
	}
	return search, " ORDER BY " + strings.Join(ordering, ", "), args, nil
}
