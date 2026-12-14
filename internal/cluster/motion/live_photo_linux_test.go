package motion

import (
	"context"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/runtime"
	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/motionstore"
	"github.com/zerolink-m/zerohome-go/internal/motion"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

func TestPhotoFactoryMySQL(t *testing.T) {
	init, gops := syntheticGOPs(t, "blue", "red")
	db, exec := privateMotionMySQL(t)
	repo := store.Store{DB: db}
	root := t.TempDir()
	photos, err := motionstore.Open(root, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer photos.Close()
	hub := ingest.New(0, 0)
	gen := hub.Generation().ID
	feed := func(data []byte) {
		t.Helper()
		if err := hub.Feed(gen, data); err != nil {
			t.Fatal(err)
		}
	}
	feed(init)
	feed(gops[0])
	var manager motion.Manager
	sources := map[int64]PinnedSource{7: {Hub: hub, Generation: gen}}
	probe := &liveProbe{t: t, channel: 2, first: make(chan struct{})}
	firstPlate := make(chan struct{})
	revoked := make(chan struct{})
	continued := make(chan struct{})
	pause := make(chan struct{})
	reads := 0
	cfg := PhotoConfig{Engine: probe.infer, RestartLimit: 1,
		OnFrameError: func(err error) { t.Errorf("frame error: %v", err) },
		ReadPlate: func(ctx context.Context, _ motion.Frame, _ motion.Box) (string, error) {
			reads++
			if reads == 1 {
				close(firstPlate)
				return "FIRST", nil
			}
			if reads == 2 {
				// Only the guest loses access, after matching but before commit.
				_, err := db.ExecContext(ctx, `UPDATE invitations SET status='pending' WHERE device_type='cams' AND device_id=7 AND recipient_id=2`)
				close(revoked)
				return "REVOKED", err
			}
			// A subsequent match proves the rejected write did not kill the
			// session. Keep the camera eligible until the test checks the result.
			close(continued)
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-pause:
			}
			_, err := db.ExecContext(ctx, `UPDATE cams SET motion_paused=1 WHERE id=7`)
			return "STALE", err
		},
	}
	if _, err := NewPhotoFactory("node", &manager, sources, repo, cfg); err == nil {
		t.Fatal("implicit storage accepted")
	}
	cfg.Local = photos
	cfg.S3 = new(motionstore.S3)
	if _, err := NewPhotoFactory("node", &manager, sources, repo, cfg); err == nil {
		t.Fatal("ambiguous storage accepted")
	}
	cfg.S3 = nil
	factory, err := NewPhotoFactory("node", &manager, sources, repo, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if hub.Viewers() != 0 || probe.seen {
		t.Fatal("construction started analysis")
	}
	// Only an accepted guest has car detection and OCR enabled.
	exec(`UPDATE push_settings SET motion_detection_enabled=0`)
	exec(`INSERT INTO users (id,name,surname,email,password,updated_at,added_at) VALUES (2,'A','B','guest@example.test','',1,1)`)
	exec(`INSERT INTO invitations (email,invited_by,status,device_type,device_id,invited_at,recipient_id) VALUES ('guest@example.test',1,'accepted','cams',7,1,2)`)
	exec(`INSERT INTO push_settings (user_id,device_type,device_id,motion_detection_enabled,motion_license_plate_ocr,created_at,updated_at) VALUES (2,'cams',7,1,1,1,1)`)
	runner, err := worker.New(store.ClusterLeaseDBClock{Store: repo}, worker.Config{NodeID: "node", TTL: 30 * time.Second, RenewInterval: 10 * time.Second, StopTimeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancelCause(t.Context())
	done := make(chan struct{})
	var result error
	go func() {
		defer close(done)
		result = runner.Run(ctx, worker.Key{Function: "motion", ResourceID: 7}, runtime.TaskHooks(factory, cancel))
	}()
	defer func() {
		cancel(nil)
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("worker cleanup timeout")
		}
	}()
	deadline := time.After(10 * time.Second)
	for hub.Viewers() == 0 {
		select {
		case <-done:
			t.Fatalf("before subscription: %v", result)
		case <-deadline:
			t.Fatal("subscription timeout")
		case <-time.After(time.Millisecond):
		}
	}
	feed(gops[1])
	select {
	case <-probe.first:
	case <-done:
		t.Fatalf("before inference: %v", result)
	case <-deadline:
		t.Fatal("inference timeout")
	}
	time.Sleep(650 * time.Millisecond) // tracker needs 500ms between receipt timestamps
	feed(gops[2])
	select {
	case <-firstPlate:
	case <-done:
		t.Fatalf("before OCR: %v", result)
	case <-deadline:
		t.Fatal("OCR timeout")
	}
	feed(gops[3])
	select {
	case <-revoked:
	case <-done:
		t.Fatalf("before revocation: %v", result)
	case <-deadline:
		t.Fatal("revocation timeout")
	}
	feed(gops[4])
	select {
	case <-continued:
	case <-done:
		t.Fatalf("guest revocation stopped the camera: %v", result)
	case <-deadline:
		t.Fatal("no frame processed after guest revocation")
	}
	var enabled bool
	if err := db.QueryRowContext(t.Context(), `SELECT enabled=1 AND motion_paused IS FALSE FROM cams WHERE id=7`).Scan(&enabled); err != nil || !enabled {
		t.Fatalf("camera eligibility changed: %v, %v", enabled, err)
	}
	if prefs, err := repo.LoadMotionPreferences(t.Context(), 7); err != nil || len(prefs) != 0 {
		t.Fatalf("revoked guest still eligible: %+v, %v", prefs, err)
	}
	checkOnlyFirst := func() {
		t.Helper()
		var key string
		var events, jobs int
		err := db.QueryRowContext(t.Context(), `SELECT e.photo_key,(SELECT COUNT(*) FROM motion_events),(SELECT COUNT(*) FROM notification_jobs)
 FROM motion_events e JOIN notification_jobs j ON j.photo_key=e.photo_key
 WHERE e.cam_id=7 AND e.object_type='car' AND e.license_plate='FIRST' AND e.photo_state='ready' AND e.notified_user_ids='[2]'`).Scan(&key, &events, &jobs)
		if err != nil || events != 1 || jobs != 1 {
			t.Fatalf("events=%d jobs=%d err=%v", events, jobs, err)
		}
		if data, err := photos.GetScoped(7, key); err != nil || len(data) == 0 {
			t.Fatalf("photo: %v bytes=%d", err, len(data))
		}
		files := 0
		err = filepath.WalkDir(root, func(_ string, entry fs.DirEntry, err error) error {
			if err == nil && !entry.IsDir() {
				files++
			}
			return err
		})
		if err != nil || files != 1 {
			t.Fatalf("photo files=%d err=%v", files, err)
		}
	}
	checkOnlyFirst()
	close(pause)
	select {
	case <-done:
	case <-deadline:
		t.Fatal("worker continued after pause")
	}
	// TaskHooks fences the node on an unrequested clean session exit.
	status, ok := manager.Status(7)
	if !ok || status.Running || status.Err != nil || reads != 3 || hub.Viewers() != 0 || result == nil || !strings.Contains(result.Error(), "unexpected task exit") {
		t.Fatalf("status=%+v reads=%d viewers=%d result=%v", status, reads, hub.Viewers(), result)
	}
	checkOnlyFirst()
}
