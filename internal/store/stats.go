package store

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

type UserStats struct {
	TotalUsers     int64 `json:"total_users"`
	ActiveSessions int64 `json:"active_sessions"`
	ActiveShares   int64 `json:"active_shares"`
}

type CameraStats struct {
	Total            int64 `json:"total"`
	Enabled          int64 `json:"enabled"`
	Disabled         int64 `json:"disabled"`
	ONVIFEnabled     int64 `json:"onvif_enabled"`
	PTZEnabled       int64 `json:"ptz_enabled"`
	RecordingEnabled int64 `json:"recording_enabled"`
}

type MotionCameraStats struct {
	CameraID int64 `json:"cam_id"`
	Events   int64 `json:"events"`
}

type MotionStats struct {
	TotalEvents           int64               `json:"total_events"`
	EventsByObject        map[string]int64    `json:"events_by_object"`
	AvgConfidence         float64             `json:"avg_confidence"`
	LicensePlatesDetected int64               `json:"license_plates_detected"`
	TopCameras            []MotionCameraStats `json:"top_cameras"`
}

func (s Store) checkStatsAccess(p Principal) error {
	if p.UserID <= 0 || p.Role != "admin" {
		return ErrForbidden
	}
	if s.DB == nil {
		return ErrNoDB
	}
	return nil
}

func (s Store) ReadUserStats(ctx context.Context, p Principal, now time.Time) (UserStats, error) {
	var stats UserStats
	if err := s.checkStatsAccess(p); err != nil {
		return stats, err
	}
	// The reference counts every sharing row and uses the auth idle cutoff for sessions.
	err := s.DB.QueryRowContext(ctx, `SELECT
		(SELECT COUNT(*) FROM users),
		(SELECT COUNT(*) FROM sessions WHERE last_seen > ?),
		(SELECT COUNT(*) FROM sharings)`, idleCutoff(now)).Scan(
		&stats.TotalUsers, &stats.ActiveSessions, &stats.ActiveShares)
	if err != nil {
		return UserStats{}, fmt.Errorf("read user statistics: %w", err)
	}
	return stats, nil
}

func (s Store) ReadCameraStats(ctx context.Context, p Principal) (CameraStats, error) {
	var stats CameraStats
	if err := s.checkStatsAccess(p); err != nil {
		return stats, err
	}
	err := s.DB.QueryRowContext(ctx, `SELECT COUNT(*),
		COUNT(CASE WHEN enabled = 1 THEN 1 END),
		COUNT(CASE WHEN onvif_enabled = 1 THEN 1 END),
		COUNT(CASE WHEN onvif_ptz_enabled = 1 THEN 1 END),
		COUNT(CASE WHEN record = 1 AND connection_resource_id IS NULL THEN 1 END)
		FROM cams`).Scan(&stats.Total, &stats.Enabled, &stats.ONVIFEnabled, &stats.PTZEnabled, &stats.RecordingEnabled)
	if err != nil {
		return CameraStats{}, fmt.Errorf("read camera statistics: %w", err)
	}
	stats.Disabled = stats.Total - stats.Enabled
	return stats, nil
}

const recordingStatsCameraLimit = 1024

// ReadRecordingStatsCameraIDs returns only cameras whose persisted local path
// matches their assigned directory. As in the collector, neither enabled nor
// record_type is a filter. Never pass a database path to the filesystem.
func (s Store) ReadRecordingStatsCameraIDs(ctx context.Context, p Principal, root string) ([]int64, error) {
	if err := s.checkStatsAccess(p); err != nil {
		return nil, err
	}
	if resolved, err := ResolveRecordingRoot(root); err != nil || resolved == "" {
		return nil, ErrRecordingNotConfigured
	}
	const query = `SELECT id, LEFT(record_metadata, 65537) FROM cams
		WHERE record = 1 AND connection_resource_id IS NULL AND record_metadata IS NOT NULL LIMIT ?`
	rows, err := s.DB.QueryContext(ctx, query, recordingStatsCameraLimit+1)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []int64
	for n := 0; rows.Next(); n++ {
		if n >= recordingStatsCameraLimit {
			return nil, Error("recording statistics camera limit exceeded")
		}
		var id int64
		var raw []byte
		if err := rows.Scan(&id, &raw); err != nil {
			return nil, err
		}
		if len(raw) > 65536 {
			return nil, Error("recording statistics metadata limit exceeded")
		}
		dir, err := localRecordingDirectory(raw)
		if err == nil && MatchesCameraRecordingDirectory(root, id, dir.Path) {
			ids = append(ids, id)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return ids, nil
}

func (s Store) ReadMotionStats(ctx context.Context, p Principal, cutoff time.Time) (MotionStats, error) {
	if err := s.checkStatsAccess(p); err != nil {
		return MotionStats{}, err
	}
	// All breakdowns must describe the same set of events while writes continue.
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return MotionStats{}, fmt.Errorf("begin motion statistics read: %w", err)
	}
	defer tx.Rollback()

	stats := MotionStats{EventsByObject: map[string]int64{}, TopCameras: []MotionCameraStats{}}
	const events = ` FROM motion_events WHERE detected_at >= ?`
	since := cutoff.Unix()
	err = tx.QueryRowContext(ctx, `SELECT COUNT(*), COALESCE(AVG(confidence), 0), COUNT(license_plate)`+events, since).Scan(
		&stats.TotalEvents, &stats.AvgConfidence, &stats.LicensePlatesDetected)
	if err != nil {
		return MotionStats{}, fmt.Errorf("read motion statistics totals: %w", err)
	}
	if stats.TotalEvents != 0 {
		if err := scanMotionStatsRows(ctx, tx, `SELECT object_type, COUNT(*)`+events+` GROUP BY object_type`, since, func(rows *sql.Rows) error {
			var object string
			var count int64
			if err := rows.Scan(&object, &count); err != nil {
				return err
			}
			stats.EventsByObject[object] = count
			return nil
		}); err != nil {
			return MotionStats{}, fmt.Errorf("read motion statistics by object: %w", err)
		}
		if err := scanMotionStatsRows(ctx, tx, `SELECT cam_id, COUNT(*)`+events+` GROUP BY cam_id ORDER BY COUNT(*) DESC, cam_id ASC LIMIT 10`, since, func(rows *sql.Rows) error {
			var camera MotionCameraStats
			if err := rows.Scan(&camera.CameraID, &camera.Events); err != nil {
				return err
			}
			stats.TopCameras = append(stats.TopCameras, camera)
			return nil
		}); err != nil {
			return MotionStats{}, fmt.Errorf("read motion statistics by camera: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return MotionStats{}, fmt.Errorf("end motion statistics read: %w", err)
	}
	return stats, nil
}

func scanMotionStatsRows(ctx context.Context, tx *sql.Tx, query string, since int64, scan func(*sql.Rows) error) error {
	rows, err := tx.QueryContext(ctx, query, since)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := scan(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}
