package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// ShareScope is an exact share resource. Filename is used only for recordings.
type ShareScope struct {
	Type       string `json:"type"`
	DeviceType string `json:"device_type"`
	DeviceID   int64  `json:"device_id"`
	Filename   string `json:"filename"`
}

func (s ShareScope) Valid() bool {
	if s.DeviceID <= 0 {
		return false
	}
	switch s.Type {
	case "stream":
		return s.DeviceType == "cams" && s.Filename == ""
	case "device_use":
		return s.DeviceType == "switches" && s.Filename == ""
	case "record":
		return s.DeviceType == "cams" && s.Filename != ""
	default:
		return false
	}
}

// CheckShareAccess verifies the current row on every authorization. Like Python's
// resolvers, it binds the row to the signed scope, not the JWT's informational
// user_id. Deletion or a scope change invalidates subsequent checks.
func (s Store) CheckShareAccess(ctx context.Context, shareID int64, scope ShareScope) error {
	if shareID <= 0 || !scope.Valid() {
		return ErrShareInvalidScope
	}
	if s.DB == nil {
		return ErrNoDB
	}
	var row ShareScope
	var filename sql.NullString
	err := s.DB.QueryRowContext(ctx, "SELECT `type`, device_type, device_id, filename FROM sharings WHERE id = ?", shareID).
		Scan(&row.Type, &row.DeviceType, &row.DeviceID, &filename)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrShareNotFound
	}
	if err != nil {
		return fmt.Errorf("check share access: %w", err)
	}
	// Compare in Go to avoid case/accent-insensitive MySQL collations.
	if row.Type != scope.Type || row.DeviceType != scope.DeviceType || row.DeviceID != scope.DeviceID ||
		(scope.Type == "record" && (!filename.Valid || filename.String != scope.Filename)) {
		return ErrShareNotFound
	}
	return nil
}
