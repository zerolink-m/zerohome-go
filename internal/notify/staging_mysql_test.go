package notify_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/zerolink-m/zerohome-go/internal/notify"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const (
	stagingCameraID = 101
	stagingOwner    = 1
	stagingOptOut   = 2
	stagingRevoked  = 3
	stagingRetry    = 4
	stagingNode     = "synthetic-notify-worker"
	stagingCamera   = "synthetic camera"
)

// This starts a new server: no app, existing server, TCP listener, or delivery transport.
//
//	ZEROHOME_NOTIFY_TEST_MYSQLD=/absolute/path/to/mysqld go test ./internal/notify -run '^TestStagingMySQLNotificationPipeline$' -count=1 -v
func TestStagingMySQLNotificationPipeline(t *testing.T) {
	db := stagingMySQL(t)
	s := store.Store{DB: db}

	t.Run("persist_and_deliver_once", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		jobID, text := stagingMotionJob(t, ctx, db, s, stagingOwner)
		sink := &stagingCaptureSink{store: s, jobID: jobID, text: text, allowed: []int64{stagingOwner}}
		worker := stagingWorker(t, s, sink)
		stagingBatch(t, ctx, worker, 1, nil)
		stagingSettled(t, ctx, db, jobID, 1)
		stagingBatch(t, ctx, worker, 0, nil)
		sink.assert(t, []stagingDelivery{{stagingOwner, 1}}, nil, nil)
	})

	t.Run("refuse_opt_out_and_revocation_after_load", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		jobID, text := stagingMotionJob(t, ctx, db, s, stagingOwner, stagingOptOut, stagingRevoked)
		// These recipients were in the real source snapshot. Remove consent/access
		// only when the worker hands the already-loaded message to the sink.
		sink := &stagingCaptureSink{store: s, jobID: jobID, text: text, allowed: []int64{stagingOwner, stagingOptOut, stagingRevoked}}
		sink.beforeCheck = func(ctx context.Context, id int64) error {
			var result sql.Result
			var err error
			switch id {
			case stagingOptOut:
				result, err = db.ExecContext(ctx, `UPDATE push_settings SET enabled = 0 WHERE user_id = ? AND device_type = 'cams' AND device_id = ?`, id, stagingCameraID)
			case stagingRevoked:
				result, err = db.ExecContext(ctx, `DELETE FROM invitations WHERE device_type = 'cams' AND device_id = ? AND email = 'revoked@example.invalid'`, stagingCameraID)
			default:
				return nil
			}
			if err != nil {
				return err
			}
			if n, err := result.RowsAffected(); err != nil || n != 1 {
				return fmt.Errorf("fixture revocation affected %d rows: %v", n, err)
			}
			return nil
		}
		worker := stagingWorker(t, s, sink)
		stagingBatch(t, ctx, worker, 1, nil)
		stagingSettled(t, ctx, db, jobID, 1)
		stagingBatch(t, ctx, worker, 0, nil)
		sink.assert(t, []stagingDelivery{{stagingOwner, 1}}, []stagingDelivery{{stagingOptOut, 1}, {stagingRevoked, 1}}, nil)
	})

	t.Run("retry_only_the_failed_recipient", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		jobID, text := stagingMotionJob(t, ctx, db, s, stagingOwner, stagingRetry)
		sink := &stagingCaptureSink{store: s, jobID: jobID, text: text, allowed: []int64{stagingOwner, stagingRetry}, failFirst: true}
		stagingBatch(t, ctx, stagingWorker(t, s, sink), 1, notify.ErrDelivery)
		sink.assert(t, []stagingDelivery{{stagingOwner, 1}}, nil, []stagingDelivery{{stagingRetry, 1}})

		var state string
		var attempts, available, updated int64
		var delivered []byte
		if err := db.QueryRowContext(ctx, `SELECT state, attempts, available_at, updated_at, JSON_EXTRACT(payload, '$.delivered')
			FROM notification_jobs WHERE id = ?`, jobID).Scan(&state, &attempts, &available, &updated, &delivered); err != nil {
			t.Fatal(err)
		}
		if state != "pending" || attempts != 1 || available-updated != 15 {
			t.Fatalf("retry state=%q attempts=%d backoff=%ds; want pending/1/15s", state, attempts, available-updated)
		}
		stagingAssertIDs(t, delivered, []int64{stagingOwner})
		if claims, err := s.ClaimNotificationJobs(ctx, "synthetic-early-probe", available-1, 1, 60); err != nil || len(claims) != 0 {
			t.Fatalf("claim before retry deadline: claims=%v err=%v", claims, err)
		}
		// Advance just this fixture's deadline instead of sleeping. A fresh worker
		// must use DB progress; the sink's capture does not implement deduplication.
		stagingExec(t, ctx, db, `UPDATE notification_jobs SET available_at = UNIX_TIMESTAMP() - 1 WHERE id = ?`, jobID)
		worker := stagingWorker(t, s, sink)
		stagingBatch(t, ctx, worker, 1, nil)
		stagingSettled(t, ctx, db, jobID, 2)
		stagingBatch(t, ctx, worker, 0, nil)
		sink.assert(t, []stagingDelivery{{stagingOwner, 1}, {stagingRetry, 2}}, nil, []stagingDelivery{{stagingRetry, 1}})
	})
}

type stagingDelivery struct{ recipient, generation int64 }

// This sink has no transport. Only the exact fixture message and known mock
// recipients may proceed to the fresh store authorization check or capture.
// Calls are serial (worker concurrency 1), inspected only after DeliverBatch returns.
type stagingCaptureSink struct {
	store                     store.Store
	jobID                     int64
	text                      string
	allowed                   []int64
	beforeCheck               func(context.Context, int64) error
	failFirst                 bool
	captured, refused, failed []stagingDelivery
	unexpected                error
}

func (s *stagingCaptureSink) Deliver(ctx context.Context, claim store.NotificationClaim, msg notify.Message, id int64) (bool, error) {
	if claim.ID != s.jobID || claim.NodeID != stagingNode || claim.Generation < 1 ||
		msg.Kind != "motion" || msg.DeviceType != "cams" || msg.DeviceID != stagingCameraID ||
		msg.Text != s.text || msg.PhotoKey != "" || len(msg.Photo) != 0 {
		s.unexpected = errors.New("unexpected synthetic claim or message")
		return false, s.unexpected
	}
	if !slices.Contains(s.allowed, id) {
		s.unexpected = fmt.Errorf("unexpected synthetic recipient %d", id)
		return false, s.unexpected
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if s.beforeCheck != nil {
		if err := s.beforeCheck(ctx, id); err != nil {
			s.unexpected = err
			return false, err
		}
	}
	ok, err := s.store.CheckNotificationRecipient(ctx, claim, id)
	if err != nil {
		s.unexpected = err
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	entry := stagingDelivery{id, claim.Generation}
	if !ok {
		s.refused = append(s.refused, entry)
		return false, nil
	}
	if s.failFirst && id == stagingRetry && claim.Generation == 1 {
		s.failed = append(s.failed, entry)
		return false, errors.New("synthetic delivery failure")
	}
	s.captured = append(s.captured, entry)
	return true, nil
}

func (s *stagingCaptureSink) assert(t *testing.T, captured, refused, failed []stagingDelivery) {
	t.Helper()
	if s.unexpected != nil {
		t.Fatal(s.unexpected)
	}
	if !slices.Equal(s.captured, captured) || !slices.Equal(s.refused, refused) || !slices.Equal(s.failed, failed) {
		t.Fatalf("sink captured/refused/failed = %v/%v/%v; want %v/%v/%v", s.captured, s.refused, s.failed, captured, refused, failed)
	}
}

func stagingWorker(t *testing.T, s store.Store, sink notify.Sink) *notify.Worker {
	t.Helper()
	w, err := notify.NewWorker(s, notify.MySQLSource{Store: s}, sink, stagingNode, 1)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func stagingBatch(t *testing.T, ctx context.Context, w *notify.Worker, want int, wantErr error) {
	t.Helper()
	if n, err := w.DeliverBatch(ctx); n != want || (wantErr == nil && err != nil) ||
		(wantErr != nil && (err == nil || err.Error() != wantErr.Error() || !errors.Is(err, wantErr))) {
		t.Fatalf("DeliverBatch = (%d, %v); want (%d, %v)", n, err, want, wantErr)
	}
}

func stagingSettled(t *testing.T, ctx context.Context, db *sql.DB, jobID, wantGeneration int64) {
	t.Helper()
	var state, node string
	var attempts, generation int64
	if err := db.QueryRowContext(ctx, `SELECT state, claimed_by, attempts, claimed_generation FROM notification_jobs WHERE id = ?`, jobID).
		Scan(&state, &node, &attempts, &generation); err != nil {
		t.Fatal(err)
	}
	if state != "sent" || node != stagingNode || attempts != wantGeneration || generation != wantGeneration {
		t.Fatalf("settled row = (%q, %q, %d, %d); want (sent, %q, %d, %d)", state, node, attempts, generation, stagingNode, wantGeneration, wantGeneration)
	}
}

func stagingMotionJob(t *testing.T, ctx context.Context, db *sql.DB, s store.Store, ids ...int64) (int64, string) {
	t.Helper()
	// Each case gets fresh rows, including when a preceding assertion failed.
	for _, stmt := range []string{`DELETE FROM notification_jobs`, `DELETE FROM motion_events`, `DELETE FROM push_settings`, `DELETE FROM invitations`} {
		stagingExec(t, ctx, db, stmt)
	}
	for _, id := range ids {
		stagingExec(t, ctx, db, `INSERT INTO push_settings VALUES (?, 'cams', ?, 1, 1, 0, 0.5, 0.125, 1)`, id, stagingCameraID)
		if id != stagingOwner {
			stagingExec(t, ctx, db, `INSERT INTO invitations SELECT 'cams', ?, 'accepted', email, id FROM users WHERE id = ?`, stagingCameraID, id)
		}
	}
	// Age the detection past the photo grace period to exercise text-only
	// delivery without preparing, opening, or sending any attachment.
	d := store.MotionDetection{DetectedAt: time.Now().Add(-2 * time.Minute).Unix(), ObjectType: "person",
		Confidence: 0.875, ObjectSize: 0.25, X: 4, Y: 8, Width: 32, Height: 64}
	out, err := s.PersistMotionDetection(ctx, stagingCameraID, d)
	if err != nil || out.EventID <= 0 || out.JobID <= 0 || !strings.HasPrefix(out.PhotoKey, "motion/101/") {
		t.Fatalf("PersistMotionDetection = (%+v, %v)", out, err)
	}
	var cam, detected, x, y, width, height int64
	var confidence, size float64
	var object, key, photoState string
	var recipients []byte
	if err := db.QueryRowContext(ctx, `SELECT cam_id, detected_at, object_type, confidence, object_size, photo_key, photo_state,
		bbox_x, bbox_y, bbox_width, bbox_height, notified_user_ids FROM motion_events WHERE id = ?`, out.EventID).
		Scan(&cam, &detected, &object, &confidence, &size, &key, &photoState, &x, &y, &width, &height, &recipients); err != nil {
		t.Fatal(err)
	}
	if cam != stagingCameraID || detected != d.DetectedAt || object != d.ObjectType || confidence != d.Confidence || size != d.ObjectSize ||
		key != out.PhotoKey || photoState != "uploading" || x != d.X || y != d.Y || width != d.Width || height != d.Height {
		t.Fatalf("committed motion event %d does not match the fixture", out.EventID)
	}
	stagingAssertIDs(t, recipients, ids)

	var state, kind, device, text string
	var attempts, available int64
	var payload []byte
	if err := db.QueryRowContext(ctx, `SELECT state, kind, device_type, device_id, message, photo_key, attempts, available_at,
		JSON_EXTRACT(payload, '$.user_ids'), JSON_UNQUOTE(JSON_EXTRACT(payload, '$.object_type')) FROM notification_jobs WHERE id = ?`, out.JobID).
		Scan(&state, &kind, &device, &cam, &text, &key, &attempts, &available, &payload, &object); err != nil {
		t.Fatal(err)
	}
	if state != "pending" || kind != "motion" || device != "cams" || cam != stagingCameraID || !strings.Contains(text, `"`+stagingCamera+`"`) ||
		key != out.PhotoKey || attempts != 0 || available != d.DetectedAt || object != d.ObjectType {
		t.Fatalf("committed notification job %d does not match the fixture", out.JobID)
	}
	stagingAssertIDs(t, payload, ids)
	return out.JobID, text
}

func stagingAssertIDs(t *testing.T, raw []byte, want []int64) {
	t.Helper()
	var got []int64
	if err := json.Unmarshal(raw, &got); err != nil || !slices.Equal(got, want) {
		t.Fatalf("recipient IDs = %s; want %v (decode error %v)", raw, want, err)
	}
}

func stagingExec(t *testing.T, ctx context.Context, db *sql.DB, query string, args ...any) {
	t.Helper()
	if _, err := db.ExecContext(ctx, query, args...); err != nil {
		t.Fatalf("fixture SQL %q: %v", query, err)
	}
}

func stagingMySQL(t *testing.T) *sql.DB {
	t.Helper()
	binary := os.Getenv("ZEROHOME_NOTIFY_TEST_MYSQLD")
	if binary == "" {
		t.Skip("set ZEROHOME_NOTIFY_TEST_MYSQLD to the absolute path to a local MySQL 8 server binary")
	}
	if !filepath.IsAbs(binary) {
		t.Fatal("ZEROHOME_NOTIFY_TEST_MYSQLD must be an absolute path, not a DSN or command name")
	}
	dir := t.TempDir()
	socket := filepath.Join(dir, "mysql.sock")
	log := filepath.Join(dir, "mysql.log")
	args := []string{"--no-defaults", "--datadir=" + filepath.Join(dir, "data"), "--tmpdir=" + dir,
		"--socket=" + socket, "--pid-file=" + filepath.Join(dir, "mysql.pid"), "--log-error=" + log,
		"--skip-networking", "--mysqlx=OFF", "--skip-log-bin", "--secure-file-priv=NULL"}
	if os.Geteuid() == 0 {
		args = append(args, "--user=root") // The temporary directory is private to the test process.
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	if output, err := exec.CommandContext(ctx, binary, append(slices.Clone(args), "--initialize-insecure")...).CombinedOutput(); err != nil {
		contents, _ := os.ReadFile(log)
		t.Fatalf("initialize disposable MySQL: %v\n%s\n%s", err, output, contents)
	}
	cmd := exec.Command(binary, args...)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var exitErr error
	exited := make(chan struct{})
	go func() {
		exitErr = cmd.Wait()
		close(exited)
	}()
	t.Cleanup(func() {
		select {
		case <-exited:
			return
		default:
			_ = cmd.Process.Signal(syscall.SIGTERM)
		}
		select {
		case <-exited:
			if exitErr != nil {
				t.Errorf("disposable MySQL shutdown: %v", exitErr)
			}
		case <-time.After(10 * time.Second):
			_ = cmd.Process.Kill()
			<-exited
			t.Error("disposable MySQL did not stop gracefully")
		}
	})

	cfg := mysql.NewConfig()
	cfg.User, cfg.Net, cfg.Addr = "root", "unix", socket
	cfg.Timeout = time.Second
	open := func() *sql.DB {
		connector, err := mysql.NewConnector(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return sql.OpenDB(connector)
	}
	admin := open()
	defer admin.Close()
	for {
		err := admin.PingContext(ctx)
		if err == nil {
			break
		}
		select {
		case <-exited:
			contents, _ := os.ReadFile(log)
			t.Fatalf("disposable MySQL exited: %v\n%s", exitErr, contents)
		case <-ctx.Done():
			contents, _ := os.ReadFile(log)
			t.Fatalf("waiting for disposable MySQL: %v\n%s", err, contents)
		case <-time.After(100 * time.Millisecond):
		}
	}
	var version string
	var skipNetworking bool
	if err := admin.QueryRowContext(ctx, `SELECT VERSION(), @@skip_networking`).Scan(&version, &skipNetworking); err != nil || !skipNetworking {
		t.Fatalf("verify socket-only MySQL: version=%q skip_networking=%v err=%v", version, skipNetworking, err)
	}
	t.Logf("disposable MySQL %s (Unix socket only)", version)
	stagingExec(t, ctx, admin, `CREATE DATABASE notify_fixture CHARACTER SET utf8mb4`)
	cfg.DBName = "notify_fixture"
	db := open()
	t.Cleanup(func() { _ = db.Close() })
	for _, stmt := range []string{
		`CREATE TABLE users (id BIGINT PRIMARY KEY, role VARCHAR(16) NOT NULL, email VARCHAR(255) NOT NULL, motion_detection_allowed BOOLEAN NOT NULL) ENGINE=InnoDB`,
		`CREATE TABLE cams (id BIGINT PRIMARY KEY, owner BIGINT NOT NULL, name VARCHAR(64), enabled BOOLEAN NOT NULL,
			connection_resource_id BIGINT, motion_paused BOOLEAN NOT NULL) ENGINE=InnoDB`,
		`CREATE TABLE invitations (device_type VARCHAR(16) NOT NULL, device_id BIGINT NOT NULL, status VARCHAR(16) NOT NULL,
			email VARCHAR(255) NOT NULL, recipient_id BIGINT, PRIMARY KEY (device_type, device_id, email)) ENGINE=InnoDB`,
		`CREATE TABLE push_settings (user_id BIGINT NOT NULL, device_type VARCHAR(16) NOT NULL, device_id BIGINT NOT NULL,
			enabled BOOLEAN NOT NULL, motion_detection_enabled BOOLEAN NOT NULL, motion_license_plate_ocr BOOLEAN NOT NULL,
			motion_min_confidence FLOAT NOT NULL, motion_min_object_size FLOAT NOT NULL, motion_detect_person BOOLEAN NOT NULL,
			PRIMARY KEY (user_id, device_type, device_id)) ENGINE=InnoDB`,
		`CREATE TABLE motion_events (id BIGINT PRIMARY KEY AUTO_INCREMENT, cam_id BIGINT NOT NULL, detected_at BIGINT NOT NULL,
			object_type VARCHAR(16) NOT NULL, confidence FLOAT NOT NULL, object_size FLOAT NOT NULL, license_plate VARCHAR(20),
			photo_filename VARCHAR(255) NOT NULL, photo_key VARCHAR(255) NOT NULL, photo_state VARCHAR(16) NOT NULL,
			bbox_x INT NOT NULL, bbox_y INT NOT NULL, bbox_width INT NOT NULL, bbox_height INT NOT NULL, notified_user_ids JSON NOT NULL,
			KEY (cam_id, photo_key)) ENGINE=InnoDB`,
		`CREATE TABLE notification_jobs (id BIGINT PRIMARY KEY AUTO_INCREMENT, kind VARCHAR(32) NOT NULL, device_type VARCHAR(16),
			device_id BIGINT, message TEXT NOT NULL, photo_key VARCHAR(255), payload JSON NOT NULL, state VARCHAR(16) NOT NULL,
			attempts INT NOT NULL, available_at BIGINT NOT NULL, claimed_by VARCHAR(64), claimed_generation INT,
			created_at BIGINT NOT NULL, updated_at BIGINT NOT NULL, KEY (state, available_at, id)) ENGINE=InnoDB`,
		`INSERT INTO users VALUES (1, 'user', 'owner@example.invalid', 1), (2, 'user', 'opt-out@example.invalid', 1),
			(3, 'user', 'revoked@example.invalid', 1), (4, 'user', 'retry@example.invalid', 1)`,
	} {
		stagingExec(t, ctx, db, stmt)
	}
	stagingExec(t, ctx, db, `INSERT INTO cams VALUES (?, ?, ?, 1, NULL, 0)`, stagingCameraID, stagingOwner, stagingCamera)
	return db
}
