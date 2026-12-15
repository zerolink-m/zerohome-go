package store

import (
	"context"
	"database/sql"
	"strconv"
	"strings"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
)

const (
	MaxStandaloneCameras         = 16
	ErrStandaloneAllowlist Error = "invalid standalone camera allowlist"
	ErrStandaloneSource    Error = "standalone camera source unavailable"
)

// StandaloneCamera is an explicit operator authorization, not a user grant.
type StandaloneCamera struct {
	CameraID, OwnerID int64
}

// ParseStandaloneAllowlist accepts comma-separated cameraID:ownerID pairs.
func ParseStandaloneAllowlist(raw string) ([]StandaloneCamera, error) {
	// Two positive decimal int64s and two separators per entry.
	if len(raw) > MaxStandaloneCameras*40-1 || strings.Count(raw, ",") >= MaxStandaloneCameras {
		return nil, ErrStandaloneAllowlist
	}
	var list []StandaloneCamera
	for pair := range strings.SplitSeq(raw, ",") {
		camera, owner, ok := strings.Cut(pair, ":")
		id, errID := strconv.ParseInt(camera, 10, 64)
		uid, errOwner := strconv.ParseInt(owner, 10, 64)
		if !ok || errID != nil || errOwner != nil || strconv.FormatInt(id, 10) != camera || strconv.FormatInt(uid, 10) != owner {
			return nil, ErrStandaloneAllowlist
		}
		list = append(list, StandaloneCamera{id, uid})
	}
	if !ValidStandaloneList(list) {
		return nil, ErrStandaloneAllowlist
	}
	return list, nil
}

// ValidStandaloneList checks operator bindings before descriptor adoption.
func ValidStandaloneList(list []StandaloneCamera) bool {
	if len(list) == 0 || len(list) > MaxStandaloneCameras {
		return false
	}
	seen := make(map[int64]bool, len(list))
	for _, c := range list {
		if c.CameraID <= 0 || c.OwnerID <= 0 || seen[c.CameraID] {
			return false
		}
		seen[c.CameraID] = true
	}
	return true
}

// ResolveStandaloneSources resolves the entire trusted operator list or none.
// Returned sources are for in-process use only; never log them.
func (s Store) ResolveStandaloneSources(ctx context.Context, list []StandaloneCamera) (map[int64]CameraStreamSource, error) {
	return s.resolveStandaloneSources(ctx, list, nil)
}

// ReadStandaloneSource checks viewer visibility and the operator grant in one
// snapshot. A viewer (including an admin) cannot override an owner binding.
func (s Store) ReadStandaloneSource(ctx context.Context, viewer Principal, camera StandaloneCamera) (CameraStreamSource, error) {
	if viewer.UserID <= 0 {
		return CameraStreamSource{}, ErrForbidden
	}
	sources, err := s.resolveStandaloneSources(ctx, []StandaloneCamera{camera}, &viewer)
	if err != nil {
		return CameraStreamSource{}, ErrCameraNotFound
	}
	return sources[camera.CameraID], nil
}

func (s Store) resolveStandaloneSources(ctx context.Context, list []StandaloneCamera, viewer *Principal) (map[int64]CameraStreamSource, error) {
	if !ValidStandaloneList(list) {
		return nil, ErrStandaloneAllowlist
	}
	if s.DB == nil {
		return nil, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, ErrStandaloneSource
	}
	defer tx.Rollback()

	// Require one exact key and literal false, never the API's missing-key default.
	const mode = "SELECT COUNT(*), COUNT(CASE WHEN CAST(`key` AS BINARY) = 'CLUSTER_ENABLED'" +
		" AND CAST(value AS BINARY) = 'false' THEN 1 END)" +
		" FROM global_settings WHERE `key` = 'CLUSTER_ENABLED'"
	var total, standalone int
	if err := tx.QueryRowContext(ctx, mode).Scan(&total, &standalone); err != nil || total != 1 || standalone != 1 {
		return nil, ErrStandaloneSource
	}
	where := " FROM cams AS cam WHERE TRUE"
	var args []any
	if viewer != nil {
		where, args = cameraVisibility(*viewer)
	}
	query := `SELECT cam.address, cam.port, cam.path, cam.username, cam.password` + where + `
 AND cam.id = ? AND cam.owner = ? AND cam.enabled = 1 AND cam.connection_resource_id IS NULL
 AND CAST(cam.protocol AS BINARY) = 'rtsp'
 AND OCTET_LENGTH(cam.address) + OCTET_LENGTH(cam.path) + OCTET_LENGTH(cam.username) + OCTET_LENGTH(cam.password) <= 16384`
	sources := make(map[int64]CameraStreamSource, len(list))
	for _, c := range list {
		var src CameraStreamSource
		err := tx.QueryRowContext(ctx, query, append(args, c.CameraID, c.OwnerID)...).Scan(&src.Address, &src.Port, &src.Path, &src.Username, &src.Password)
		if err != nil || !usableStandaloneSource(c.CameraID, src) {
			return nil, ErrStandaloneSource
		}
		sources[c.CameraID] = src
	}
	if err := tx.Commit(); err != nil {
		return nil, ErrStandaloneSource
	}
	return sources, nil
}

func usableStandaloneSource(id int64, src CameraStreamSource) bool {
	// Match the worker's bounded NUL-separated descriptor without building it.
	n := len("ZHSRC1") + 6 + len(strconv.FormatInt(id, 10)) + len(strconv.Itoa(src.Port))
	for _, v := range []string{src.Address, src.Path, src.Username, src.Password} {
		n += len(v)
		if n > 16<<10 || strings.IndexByte(v, 0) >= 0 {
			return false
		}
	}
	if strings.Contains(src.Path, "://") || src.Address == "[]" {
		return false
	}
	_, err := ingest.RTSPSource(src.Address, src.Port, src.Path, src.Username, src.Password)
	return err == nil
}

// RevalidateStandaloneSource must succeed before restarting a pinned worker.
// Rotation requires a fresh resolution and binding, never reuse of stale data.
func (s Store) RevalidateStandaloneSource(ctx context.Context, c StandaloneCamera, pinned CameraStreamSource) error {
	current, err := s.ResolveStandaloneSources(ctx, []StandaloneCamera{c})
	if err != nil {
		return err
	}
	if current[c.CameraID] != pinned {
		return ErrStandaloneSource
	}
	return nil
}
