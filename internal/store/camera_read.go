package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
)

const ErrCameraNotFound Error = "camera not found"

// CameraMetadata is the persisted camera view. CameraOwnerMetadata is only
// populated by the repository for the owner or an administrator.
type CameraMetadata struct {
	ID                   int64   `json:"id"`
	Owner                int64   `json:"owner"`
	Name                 string  `json:"name"`
	Enabled              int64   `json:"enabled"`
	Protocol             *string `json:"protocol"`
	Address              *string `json:"address"`
	Port                 int64   `json:"port"`
	Path                 string  `json:"path"`
	ControlProtocol      *string `json:"control_protocol"`
	ONVIFEnabled         int64   `json:"onvif_enabled"`
	ONVIFSnapshotEnabled int64   `json:"onvif_snapshot_enabled"`
	ONVIFPTZEnabled      int64   `json:"onvif_ptz_enabled"`
	Record               int64   `json:"record"`
	RecordType           *string `json:"record_type"`
	LastUsed             *int64  `json:"last_used"`
	LastUsedBy           *int64  `json:"last_used_by"`
	LastWatched          *int64  `json:"last_watched"`
	LastWatchedBy        *int64  `json:"last_watched_by"`
	UpdatedAt            int64   `json:"updated_at"`
	AddedAt              int64   `json:"added_at"`
	*CameraOwnerMetadata
}

type CameraOwnerMetadata struct {
	Notify          int64           `json:"notify"`
	Username        string          `json:"username"`
	Password        string          `json:"password"`
	ControlAddress  *string         `json:"control_address"`
	ControlPort     *int64          `json:"control_port"`
	ControlUsername *string         `json:"control_username"`
	ControlPassword *string         `json:"control_password"`
	RecordMetadata  json.RawMessage `json:"record_metadata"`
}

// Availability is mandatory even for owners and admins. The ordinary grant
// allows owners to see disabled cameras but requires enabled = 1 for invitees.
// Direct invitations require directRecipientMatch; connection grants
// are tied to the recipient ID and to a camera resource of the camera's owner.
const cameraAvailable = ` FROM cams AS cam
 LEFT JOIN connection_resources AS resource ON resource.id = cam.connection_resource_id
 LEFT JOIN connections AS conn ON conn.id = resource.connection_id
 WHERE (cam.connection_resource_id IS NULL OR (resource.available = 1 AND conn.enabled = 1))`

const cameraGrant = ` AND (cam.owner = ? OR (cam.enabled = 1 AND EXISTS (
 SELECT 1 FROM invitations AS i LEFT JOIN users AS u ON u.id = ?
 WHERE i.status = 'accepted' AND (
  (i.device_type = 'cams' AND i.device_id = cam.id AND ` + directRecipientMatch + `)
  OR (i.device_type = 'connections' AND i.device_id = conn.id AND i.recipient_id = ?
      AND resource.resource_type = 'camera' AND conn.uid = cam.owner)
 )
)))`

func cameraVisibility(p Principal) (string, []any) {
	if p.Role == "admin" {
		return cameraAvailable, nil
	}
	return cameraAvailable + cameraGrant, []any{p.UserID, p.UserID, p.UserID}
}

func cameraProjection(p Principal) (string, []any) {
	const publicFields = `cam.id, cam.owner, cam.name, cam.enabled, cam.protocol,
 cam.port, cam.control_protocol, cam.onvif_enabled, cam.onvif_snapshot_enabled, cam.onvif_ptz_enabled,
 COALESCE(cam.record, 0), cam.record_type, cam.last_used, cam.last_used_by, cam.last_watched, cam.last_watched_by,
 cam.updated_at, cam.added_at`
	const privateFields = `cam.address, cam.path, cam.notify, cam.username, cam.password, cam.control_address, cam.control_port,
 cam.control_username, cam.control_password, cam.record_metadata`
	if p.Role == "admin" {
		return publicFields + ", " + privateFields, nil
	}
	// Address and path can contain embedded credentials; treat them like the
	// private fields, even though Python exposes them to invitees.
	out := publicFields
	var args []any
	for col := range strings.SplitSeq(privateFields, ",") {
		out += ", " + cameraOwnerColumn(strings.TrimSpace(col))
		args = append(args, p.UserID)
	}
	return out, args
}

func cameraOwnerColumn(column string) string {
	return "CASE WHEN cam.owner = ? THEN " + column + " END"
}

// CheckCameraDiscovery uses the read grant without projecting camera sources or credentials.
func (s Store) CheckCameraDiscovery(ctx context.Context, p Principal, id int64) error {
	if p.UserID <= 0 {
		return ErrForbidden
	}
	if s.DB == nil {
		return ErrNoDB
	}
	where, args := cameraVisibility(p)
	var one int
	err := s.DB.QueryRowContext(ctx, `SELECT 1`+where+` AND cam.id = ?`, append(args, id)...).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrCameraNotFound
	}
	return err
}

func (s Store) ReadCameraMetadata(ctx context.Context, p Principal, id int64) (CameraMetadata, error) {
	if p.UserID <= 0 {
		return CameraMetadata{}, ErrForbidden
	}
	if s.DB == nil {
		return CameraMetadata{}, ErrNoDB
	}
	selectCols, selectArgs := cameraProjection(p)
	where, args := cameraVisibility(p)
	row := s.DB.QueryRowContext(ctx, `SELECT `+selectCols+where+` AND cam.id = ?`, append(selectArgs, append(args, id)...)...)
	camera, err := scanCamera(row, p)
	if errors.Is(err, sql.ErrNoRows) {
		return CameraMetadata{}, ErrCameraNotFound
	}
	return camera, err
}

// ReadCameraMetadataBulk returns only a complete, authorized, ordered batch.
func (s Store) ReadCameraMetadataBulk(ctx context.Context, p Principal, ids []int64) ([]CameraMetadata, error) {
	if p.UserID <= 0 {
		return nil, ErrForbidden
	}
	if len(ids) == 0 || len(ids) > MaxSessionBulk {
		return nil, ErrInvalidPage
	}
	if s.DB == nil {
		return nil, ErrNoDB
	}
	cols, args := cameraProjection(p)
	where, visibilityArgs := cameraVisibility(p)
	args = append(args, visibilityArgs...)
	for _, id := range ids {
		args = append(args, id)
	}
	rows, err := s.DB.QueryContext(ctx, `SELECT `+cols+where+` AND cam.id IN (`+strings.Repeat("?,", len(ids)-1)+`?)`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	byID := make(map[int64]CameraMetadata, len(ids))
	for rows.Next() {
		row, err := scanCamera(rows, p)
		if err != nil {
			return nil, err
		}
		byID[row.ID] = row
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([]CameraMetadata, 0, len(ids))
	for _, id := range ids {
		row, ok := byID[id]
		if !ok {
			return nil, ErrCameraNotFound
		}
		out = append(out, row)
	}
	return out, nil
}

func (s Store) ListCameraMetadata(ctx context.Context, p Principal, q RuntimeQuery) ([]CameraMetadata, int, error) {
	if p.UserID <= 0 {
		return nil, 0, ErrForbidden
	}
	if q.Limit < 1 || q.Limit > 255 || q.Offset < 0 {
		return nil, 0, ErrInvalidPage
	}
	filter, order, filterArgs, orderArgs, err := cameraQuerySQL(p, q)
	if err != nil {
		return nil, 0, err
	}
	if s.DB == nil {
		return nil, 0, ErrNoDB
	}
	where, args := cameraVisibility(p)
	from := where + filter
	args = append(args, filterArgs...)
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, 0, err
	}
	defer tx.Rollback()
	var total int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*)`+from, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	out := make([]CameraMetadata, 0)
	if q.Offset < total {
		cols, selectArgs := cameraProjection(p)
		pageArgs := append(selectArgs, args...)
		pageArgs = append(pageArgs, orderArgs...)
		rows, err := tx.QueryContext(ctx, `SELECT `+cols+from+order+` LIMIT ? OFFSET ?`, append(pageArgs, q.Limit, q.Offset)...)
		if err != nil {
			return nil, 0, err
		}
		defer rows.Close()
		for rows.Next() {
			camera, err := scanCamera(rows, p)
			if err != nil {
				return nil, 0, err
			}
			out = append(out, camera)
		}
		if err := rows.Err(); err != nil {
			return nil, 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, 0, err
	}
	return out, total, nil
}

func scanCamera(row interface{ Scan(...any) error }, p Principal) (CameraMetadata, error) {
	var c CameraMetadata
	var full CameraOwnerMetadata
	var notify *int64
	var path, username, password *string
	var recordMetadata []byte
	if err := row.Scan(&c.ID, &c.Owner, &c.Name, &c.Enabled, &c.Protocol, &c.Port,
		&c.ControlProtocol, &c.ONVIFEnabled, &c.ONVIFSnapshotEnabled, &c.ONVIFPTZEnabled,
		&c.Record, &c.RecordType, &c.LastUsed, &c.LastUsedBy, &c.LastWatched, &c.LastWatchedBy, &c.UpdatedAt, &c.AddedAt,
		&c.Address, &path, &notify, &username, &password, &full.ControlAddress, &full.ControlPort, &full.ControlUsername,
		&full.ControlPassword, &recordMetadata); err != nil {
		return CameraMetadata{}, err
	}
	if p.Role == "admin" || c.Owner == p.UserID {
		if path == nil || notify == nil || username == nil || password == nil {
			return CameraMetadata{}, errors.New("missing camera owner fields")
		}
		c.Path = *path
		full.Notify, full.Username, full.Password = *notify, *username, *password
		if recordMetadata != nil {
			// The Python schema admits a JSON object or null, never an arbitrary scalar.
			var object map[string]json.RawMessage
			if err := json.Unmarshal(recordMetadata, &object); err != nil {
				return CameraMetadata{}, errors.New("invalid camera recording metadata")
			}
			full.RecordMetadata = recordMetadata
		}
		c.CameraOwnerMetadata = &full
	}
	return c, nil
}

func cameraColumn(field string) (column string, numeric bool) {
	switch field {
	case "id", "enabled", "added_at", "updated_at":
		return "cam." + field, true
	case "name", "address", "protocol":
		return "cam." + field, false
	}
	return "", false
}

// CameraNumericSearch reports whether equality on this field needs a numeric operand.
func CameraNumericSearch(field string) bool {
	_, numeric := cameraColumn(field)
	return numeric
}

func cameraQuerySQL(p Principal, q RuntimeQuery) (filterSQL, orderSQL string, filterArgs, orderArgs []any, err error) {
	var filter strings.Builder
	for _, term := range q.Search {
		column, numeric := cameraColumn(term.Field)
		if column == "" {
			return "", "", nil, nil, ErrInvalidSearch
		}
		// Use the same masked address for filtering, counting, and sorting as
		// in the response; a search must not become an oracle for a secret.
		if term.Field == "address" && p.Role != "admin" {
			column = cameraOwnerColumn(column)
			filterArgs = append(filterArgs, p.UserID)
		}
		var cond string
		var value any
		switch term.Method {
		case "equals", "exactly":
			cond, value = column+" = ?", term.Value
			if numeric {
				n, err := strconv.ParseInt(term.Value, 10, 64)
				if err != nil {
					return "", "", nil, nil, ErrInvalidSearch
				}
				value = n
			}
		case "include", "exclude", "starts", "ends":
			cond, value = sessionLike(column, numeric, term.Method, term.Value)
		default:
			return "", "", nil, nil, ErrInvalidSearch
		}
		filter.WriteString(" AND " + cond)
		filterArgs = append(filterArgs, value)
	}
	orders := make([]string, 0, len(q.Sort)+1)
	for _, term := range q.Sort {
		column, _ := cameraColumn(term.Field)
		if column == "" {
			return "", "", nil, nil, ErrInvalidSort
		}
		if term.Field == "address" && p.Role != "admin" {
			column = cameraOwnerColumn(column)
			orderArgs = append(orderArgs, p.UserID)
		}
		direction := " ASC"
		if term.Desc {
			direction = " DESC"
		}
		orders = append(orders, column+direction)
	}
	// Make pages stable when explicit sort fields tie.
	orders = append(orders, "cam.id ASC")
	return filter.String(), " ORDER BY " + strings.Join(orders, ", "), filterArgs, orderArgs, nil
}
