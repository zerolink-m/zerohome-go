package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/zerolink-m/zerohome-go/internal/listquery"
	"golang.org/x/text/cases"
	"golang.org/x/text/language"
)

const (
	ErrMotionEventNotFound Error = "motion event not found"
	MotionEventMaxLimit          = 200
)

// MotionEventMetadata mirrors the response fields, not the storage record.
// Keys, storage state, and photo contents are never fetched.
type MotionEventMetadata struct {
	ID              int64   `json:"id"`
	CameraID        int64   `json:"cam_id"`
	DetectedAt      int64   `json:"detected_at"`
	ObjectType      string  `json:"object_type"`
	Confidence      float64 `json:"confidence"`
	ObjectSize      float64 `json:"object_size"`
	LicensePlate    *string `json:"license_plate"`
	PhotoFilename   string  `json:"photo_filename"`
	BBoxX           *int64  `json:"bbox_x"`
	BBoxY           *int64  `json:"bbox_y"`
	BBoxWidth       *int64  `json:"bbox_width"`
	BBoxHeight      *int64  `json:"bbox_height"`
	NotifiedUserIDs *string `json:"notified_user_ids"`
}

const motionEventFields = `event.id, event.cam_id, event.detected_at, event.object_type, event.confidence,
 event.object_size, event.license_plate, event.photo_filename, event.bbox_x, event.bbox_y,
 event.bbox_width, event.bbox_height, event.notified_user_ids`

func scanMotionEvent(row interface{ Scan(...any) error }) (MotionEventMetadata, error) {
	var e MotionEventMetadata
	err := row.Scan(&e.ID, &e.CameraID, &e.DetectedAt, &e.ObjectType, &e.Confidence,
		&e.ObjectSize, &e.LicensePlate, &e.PhotoFilename, &e.BBoxX, &e.BBoxY, &e.BBoxWidth, &e.BBoxHeight, &e.NotifiedUserIDs)
	return e, err
}

// Motion history grants differ from ordinary camera visibility: owners,
// admins, and accepted direct invitees retain access regardless of camera or
// connection availability. A connection invite grants access only to an
// enabled camera tied to an available camera resource of its enabled connection.
func checkMotionCameraAccess(ctx context.Context, tx *sql.Tx, p Principal, cameraID int64) error {
	var owner, enabled int64
	var resourceID sql.NullInt64
	err := tx.QueryRowContext(ctx, `SELECT owner, enabled, connection_resource_id FROM cams WHERE id = ?`, cameraID).Scan(&owner, &enabled, &resourceID)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrCameraNotFound
	}
	if err != nil || p.Role == "admin" || owner == p.UserID {
		return err
	}
	if resourceID.Valid && enabled == 1 {
		var allowed bool
		err := tx.QueryRowContext(ctx, `SELECT EXISTS (
 SELECT 1 FROM connection_resources AS resource JOIN connections AS conn ON conn.id = resource.connection_id
 JOIN invitations AS inv ON inv.device_type = 'connections' AND inv.device_id = conn.id
 WHERE resource.id = ? AND resource.resource_type = 'camera' AND resource.available = 1
 AND conn.uid = ? AND conn.enabled = 1 AND inv.status = 'accepted' AND inv.recipient_id = ?
)`, resourceID.Int64, owner, p.UserID).Scan(&allowed)
		if err != nil || allowed {
			return err
		}
	}

	var email string
	err = tx.QueryRowContext(ctx, `SELECT email FROM users WHERE id = ?`, p.UserID).Scan(&email)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrForbidden
	}
	if err != nil {
		return err
	}
	rows, err := tx.QueryContext(ctx, `SELECT email FROM invitations
 WHERE device_type = 'cams' AND device_id = ? AND status = 'accepted'
 AND (recipient_id IS NULL OR recipient_id = ?)`, cameraID, p.UserID)
	if err != nil {
		return err
	}
	defer rows.Close()
	// Python matches str.lower() exactly, not a MySQL collation or Unicode
	// case folding. In particular, dotted I must not become plain ASCII i.
	lower := cases.Lower(language.Und)
	want := lower.String(email)
	for rows.Next() {
		var invited string
		if err := rows.Scan(&invited); err != nil {
			return err
		}
		if lower.String(invited) == want {
			return nil
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return ErrForbidden
}

// CheckMotionDiscovery uses the history ACL without loading event metadata or photos.
func (s Store) CheckMotionDiscovery(ctx context.Context, p Principal, id int64, detail bool) error {
	if p.UserID <= 0 {
		return ErrForbidden
	}
	if s.DB == nil {
		return ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	cameraID := id
	if detail {
		err = tx.QueryRowContext(ctx, `SELECT cam_id FROM motion_events WHERE id = ?`, id).Scan(&cameraID)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrMotionEventNotFound
		}
		if err != nil {
			return err
		}
	}
	return checkMotionCameraAccess(ctx, tx, p, cameraID)
}

func (s Store) ReadMotionEvent(ctx context.Context, p Principal, id int64) (MotionEventMetadata, error) {
	if p.UserID <= 0 {
		return MotionEventMetadata{}, ErrForbidden
	}
	if s.DB == nil {
		return MotionEventMetadata{}, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return MotionEventMetadata{}, err
	}
	defer tx.Rollback()
	e, err := scanMotionEvent(tx.QueryRowContext(ctx, `SELECT `+motionEventFields+` FROM motion_events AS event WHERE event.id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return MotionEventMetadata{}, ErrMotionEventNotFound
	}
	if err != nil {
		return MotionEventMetadata{}, err
	}
	if err := checkMotionCameraAccess(ctx, tx, p, e.CameraID); err != nil {
		return MotionEventMetadata{}, err
	}
	if err := tx.Commit(); err != nil {
		return MotionEventMetadata{}, err
	}
	return e, nil
}

func (s Store) ListMotionEvents(ctx context.Context, p Principal, cameraID int64, q RuntimeQuery) ([]MotionEventMetadata, int, error) {
	if p.UserID <= 0 {
		return nil, 0, ErrForbidden
	}
	if q.Limit < 1 || q.Limit > MotionEventMaxLimit || q.Offset < 0 {
		return nil, 0, ErrInvalidPage
	}
	if s.DB == nil {
		return nil, 0, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, 0, err
	}
	defer tx.Rollback()
	if err := checkMotionCameraAccess(ctx, tx, p, cameraID); err != nil {
		return nil, 0, err
	}
	filter, order, args, err := motionQuerySQL(q)
	if err != nil {
		return nil, 0, err
	}
	from := ` FROM motion_events AS event WHERE event.cam_id = ?` + filter
	args = append([]any{cameraID}, args...)
	var total int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*)`+from, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	out := make([]MotionEventMetadata, 0)
	if q.Offset < total {
		rows, err := tx.QueryContext(ctx, `SELECT `+motionEventFields+from+order+` LIMIT ? OFFSET ?`, append(args, q.Limit, q.Offset)...)
		if err != nil {
			return nil, 0, err
		}
		defer rows.Close()
		for rows.Next() {
			e, err := scanMotionEvent(rows)
			if err != nil {
				return nil, 0, err
			}
			out = append(out, e)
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

// MotionSearchIntegerError describes the pinned list dependency's late search
// validation (after camera authorization, before applying search).
type MotionSearchIntegerError struct{ Value string }

func (MotionSearchIntegerError) Error() string { return "motion event search value must be an integer" }

func motionColumn(field string) string {
	switch field {
	case "id", "detected_at", "object_type", "confidence", "object_size", "license_plate":
		return "event." + field
	}
	return ""
}

func motionQuerySQL(q RuntimeQuery) (string, string, []any, error) {
	var filter strings.Builder
	var args []any
	for _, term := range q.Search {
		column := motionColumn(term.Field)
		if column == "" {
			return "", "", nil, ErrInvalidSearch
		}
		switch term.Method {
		case "equals", "exactly":
			var value any = term.Value
			if term.Field == "id" || term.Field == "detected_at" {
				n, ok := listquery.ParsePythonDecimal(term.Value)
				if !ok {
					return "", "", nil, MotionSearchIntegerError{Value: term.Value}
				}
				if !n.IsInt64() {
					filter.WriteString(" AND 1=0")
					continue
				}
				value = n.Int64()
			}
			filter.WriteString(" AND " + column + " = ?")
			args = append(args, value)
		case "include", "exclude", "starts", "ends":
			predicate, pattern := sessionLike(column, true, term.Method, term.Value)
			filter.WriteString(" AND " + predicate)
			args = append(args, pattern)
		default:
			return "", "", nil, ErrInvalidSearch
		}
	}
	order := make([]string, 0, len(q.Sort)+2)
	if len(q.Sort) == 0 {
		order = append(order, "event.detected_at DESC")
	}
	for _, term := range q.Sort {
		column := motionColumn(term.Field)
		if column == "" {
			return "", "", nil, ErrInvalidSort
		}
		direction := " ASC"
		if term.Desc {
			direction = " DESC"
		}
		order = append(order, column+direction)
	}
	order = append(order, "event.id ASC")
	return filter.String(), " ORDER BY " + strings.Join(order, ", "), args, nil
}
