package store

import (
	"context"
	"database/sql"
	"time"
	"unicode/utf8"
)

const (
	MaxCameraCreateBulk          = 100
	ErrInvalidCameraCreate Error = "invalid camera creation input"
)

// NewCamera contains source and control credentials. It must not be logged.
// A nil optional control field represents SQL NULL, not a default endpoint.
type NewCamera struct {
	Name, Protocol, Address, Path, Username, Password string
	Port, Enabled, Notify                             int64
	ControlProtocol, ControlAddress                   *string
	ControlPort                                       *int64
	ControlUsername, ControlPassword                  *string
}

const insertCreatedCamera = `INSERT INTO cams
 (owner, name, enabled, notify, protocol, address, port, path, username, password,
  control_protocol, control_address, control_port, control_username, control_password, added_at, updated_at)
 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`

// CreateCameras inserts the validated batch for the authenticated owner, in input
// order and in one transaction. Partial request validation is handled before this
// call; a persistence failure always rolls back the batch. No source or control
// endpoint is contacted, even when enabled is set.
func (s Store) CreateCameras(ctx context.Context, p Principal, inputs []NewCamera, now time.Time) ([]CameraMetadata, error) {
	if p.UserID <= 0 {
		return nil, ErrForbidden
	}
	if len(inputs) == 0 || len(inputs) > MaxCameraCreateBulk {
		return nil, ErrInvalidCameraCreate
	}
	for _, input := range inputs {
		if !input.valid() {
			return nil, ErrInvalidCameraCreate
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

	ts := now.Unix()
	cols, projectionArgs := cameraProjection(p)
	rows := make([]CameraMetadata, 0, len(inputs))
	for _, c := range inputs {
		res, err := tx.ExecContext(ctx, insertCreatedCamera,
			p.UserID, c.Name, c.Enabled, c.Notify, c.Protocol, c.Address, c.Port, c.Path, c.Username, c.Password,
			c.ControlProtocol, c.ControlAddress, c.ControlPort, c.ControlUsername, c.ControlPassword, ts, ts)
		if err != nil {
			return nil, err
		}
		id, err := res.LastInsertId()
		if err != nil {
			return nil, err
		}
		if id <= 0 {
			return nil, ErrInvalidCameraCreate
		}
		row := tx.QueryRowContext(ctx, `SELECT `+cols+` FROM cams AS cam WHERE cam.id = ? AND cam.owner = ?`,
			append(projectionArgs, id, p.UserID)...)
		cam, err := scanCamera(row, p)
		if err != nil {
			return nil, err
		}
		rows = append(rows, cam)
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return rows, nil
}

func (c NewCamera) valid() bool {
	text := func(s string, min, max int) bool {
		n := utf8.RuneCountInString(s)
		return utf8.ValidString(s) && n >= min && n <= max
	}
	optional := func(s *string, max int) bool { return s == nil || text(*s, 0, max) }
	port := func(n int64) bool { return n >= 1 && n <= 65535 }
	flag := func(n int64) bool { return n == 0 || n == 1 }
	return c.Protocol == "rtsp" && (c.ControlProtocol == nil || *c.ControlProtocol == "onvif") &&
		port(c.Port) && (c.ControlPort == nil || port(*c.ControlPort)) && flag(c.Enabled) && flag(c.Notify) &&
		text(c.Name, 0, 255) && text(c.Path, 0, 255) && text(c.Address, 1, 255) &&
		text(c.Username, 1, 255) && text(c.Password, 1, 128) &&
		optional(c.ControlAddress, 255) && optional(c.ControlUsername, 255) && optional(c.ControlPassword, 128)
}
