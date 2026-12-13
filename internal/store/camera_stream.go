package store

import (
	"context"
	"database/sql"
	"errors"
)

const ErrCameraStreamClusterEnabled Error = "local camera streaming is unavailable in cluster mode"

// CameraStreamSource is for the in-process ingest path only. Its fields can
// contain credentials, including the path's query; never log this value.
type CameraStreamSource struct {
	Address  string `json:"-"`
	Port     int    `json:"-"`
	Path     string `json:"-"`
	Username string `json:"-"`
	Password string `json:"-"`
}

const cameraStreamClusterSQL = globalSettingSQL + "= 'CLUSTER_ENABLED'"

// ReadCameraStreamSource resolves credentials for an enabled, visible local
// RTSP camera. Check cluster state and camera eligibility in the same snapshot.
func (s Store) ReadCameraStreamSource(ctx context.Context, p Principal, id int64) (CameraStreamSource, error) {
	if p.UserID <= 0 {
		return CameraStreamSource{}, ErrForbidden
	}
	if id <= 0 {
		return CameraStreamSource{}, ErrCameraNotFound
	}
	if s.DB == nil {
		return CameraStreamSource{}, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return CameraStreamSource{}, err
	}
	defer tx.Rollback()

	var key string
	var raw []byte
	switch err := tx.QueryRowContext(ctx, cameraStreamClusterSQL).Scan(&key, &raw); {
	case err == nil:
		enabled, ok := decodeNodeRuntimeValue(raw, settingBool)
		if !ok {
			return CameraStreamSource{}, errInvalidGlobalSetting
		}
		if enabled.(bool) {
			return CameraStreamSource{}, ErrCameraStreamClusterEnabled
		}
	case !errors.Is(err, sql.ErrNoRows):
		return CameraStreamSource{}, err
	}

	where, args := cameraVisibility(p)
	var source CameraStreamSource
	var address *string
	err = tx.QueryRowContext(ctx, `SELECT cam.address, cam.port, cam.path, cam.username, cam.password`+where+`
 AND cam.id = ? AND cam.enabled = 1 AND cam.connection_resource_id IS NULL AND CAST(cam.protocol AS BINARY) = 'rtsp'`,
		append(args, id)...).Scan(&address, &source.Port, &source.Path, &source.Username, &source.Password)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && address == nil) {
		return CameraStreamSource{}, ErrCameraNotFound
	}
	if err != nil {
		return CameraStreamSource{}, err
	}
	if err := tx.Commit(); err != nil {
		return CameraStreamSource{}, err
	}
	source.Address = *address
	return source, nil
}
