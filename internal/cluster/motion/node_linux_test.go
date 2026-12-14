package motion

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/runtime"
	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/media/motionstore"
	"github.com/zerolink-m/zerohome-go/internal/motion"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// Return a successful third detection only after the worker is fenced. Like
// the second frame, it would otherwise produce a moving person event.
type pendingDetector struct {
	motion.Detector
	pending chan store.ClusterLease
}

func (d pendingDetector) Detect(ctx context.Context, frame motion.Frame) ([]motion.Detection, error) {
	objects, err := d.Detector.Detect(ctx, frame)
	if frame.CapturedAt.Unix() == 3 && err == nil && len(objects) == 1 {
		lease, _ := worker.CurrentLease(ctx)
		d.pending <- lease
		<-ctx.Done()
	}
	return objects, err
}

func TestMotionPhotoBeforeRenewalMySQL(t *testing.T) {
	db, exec := privateMotionMySQL(t)
	repo := store.Store{DB: db}
	root := t.TempDir()
	photos, err := motionstore.Open(root, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer photos.Close()
	write, err := LocalPhotoWriter(repo, photos)
	if err != nil {
		t.Fatal(err)
	}
	runner, err := worker.New(store.ClusterLeaseDBClock{Store: repo}, worker.Config{
		NodeID: "node", TTL: 30 * time.Second, RenewInterval: 10 * time.Second, StopTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	started := make(chan context.Context, 1)
	done := make(chan struct{})
	var result error
	go func() {
		defer close(done)
		result = runner.Run(ctx, worker.Key{Function: "motion", ResourceID: 7}, worker.Hooks{
			Start: func(work context.Context, _ store.ClusterLease) error { started <- work; return nil },
			Stop:  func(context.Context, store.ClusterLease) error { return nil },
		})
	}()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(4 * time.Second):
			t.Error("worker did not exit")
		}
	}()
	var work context.Context
	select {
	case work = <-started:
	case <-done:
		t.Fatalf("early worker exit: %v", result)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	lease, ok := worker.CurrentLease(work)
	if !ok {
		t.Fatal("missing worker lease")
	}
	d := store.MotionDetection{DetectedAt: 1, ObjectType: "person", Confidence: .9, ObjectSize: .2, Width: 200, Height: 200}
	frame := motion.Frame{Width: 640, Height: 360, Pixels: make([]byte, 640*360*3)}
	// Change one field at a time while the local grant is still valid.
	const key = " WHERE `function`='motion' AND resource_id=7"
	t.Run("expires_while_waiting_for_lock", func(t *testing.T) {
		// Shorten the persisted lease without changing the worker's local view.
		// The locking SELECT must start before expiry and resume after it.
		exec("UPDATE assignments SET expires_at=UNIX_TIMESTAMP()+3" + key)
		blocker, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer blocker.Rollback()
		var id, expires int64
		if err := blocker.QueryRowContext(ctx, "SELECT CONNECTION_ID(), expires_at FROM assignments"+key+" FOR UPDATE").Scan(&id, &expires); err != nil {
			t.Fatal(err)
		}
		writeDone := make(chan error, 1)
		go func() {
			_, err := write(work, 7, d, frame)
			writeDone <- err
		}()
		ticker := time.NewTicker(25 * time.Millisecond)
		defer ticker.Stop()
		observed := false
		for {
			var now int64
			var blocked bool
			err := blocker.QueryRowContext(ctx, `SELECT UNIX_TIMESTAMP(), EXISTS(
				SELECT 1 FROM performance_schema.data_lock_waits w
				JOIN performance_schema.threads t ON t.THREAD_ID=w.BLOCKING_THREAD_ID
				WHERE t.PROCESSLIST_ID=?)`, id).Scan(&now, &blocked)
			if err != nil {
				t.Fatal(err)
			}
			if now >= expires {
				break
			}
			observed = observed || blocked
			select {
			case err := <-writeDone:
				t.Fatalf("write finished while assignment locked: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-ticker.C:
			}
		}
		if err := blocker.Rollback(); err != nil {
			t.Fatal(err)
		}
		if err := <-writeDone; !observed || !errors.Is(err, worker.ErrFenced) {
			t.Fatalf("lock wait observed=%v, write error=%v", observed, err)
		}
	})
	for _, change := range []string{"owner_node_id='NODE'", "holder='other'", "generation=generation+1", "expires_at=UNIX_TIMESTAMP()", "owner_node_id='peer',holder='replacement',generation=generation+1"} {
		if _, err := db.ExecContext(ctx, "UPDATE assignments SET owner_node_id=?,holder=?,generation=?,expires_at=?"+key, lease.OwnerNodeID, lease.Holder, lease.Generation, lease.ExpiresAt); err != nil {
			t.Fatal(err)
		}
		exec("UPDATE assignments SET " + change + key)
		out, err := write(work, 7, d, frame)
		if current, ok := worker.CurrentLease(work); !ok || current != lease || !errors.Is(err, worker.ErrFenced) || out != (store.MotionWriteResult{}) {
			t.Fatalf("%s: current=%+v out=%+v err=%v", change, current, out, err)
		}
	}
	var events, jobs int
	if err := db.QueryRowContext(ctx, `SELECT (SELECT COUNT(*) FROM motion_events), (SELECT COUNT(*) FROM notification_jobs)`).Scan(&events, &jobs); err != nil || events != 0 || jobs != 0 {
		t.Fatalf("events=%d jobs=%d err=%v", events, jobs, err)
	}
	if entries, err := os.ReadDir(root); err != nil || len(entries) != 0 {
		t.Fatalf("photo output=%v err=%v", entries, err)
	}
	cancel()
	select {
	case <-done:
		if !errors.Is(result, worker.ErrLeaseLost) {
			t.Fatalf("stale release: %v", result)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("worker did not stop")
	}
}

func TestRunNodeMotionMySQL(t *testing.T) {
	db, exec := privateMotionMySQL(t)
	exec(`CREATE TABLE nodes (node_id VARCHAR(64) PRIMARY KEY, started_at BIGINT NOT NULL, heartbeat_at BIGINT NOT NULL, capabilities JSON, configuration JSON, version VARCHAR(64), address VARCHAR(255)) ENGINE=InnoDB`)
	exec("CREATE TABLE camera_assignment_locks (`function` VARCHAR(32) PRIMARY KEY, sequence BIGINT NOT NULL) ENGINE=InnoDB")
	exec("INSERT INTO camera_assignment_locks VALUES ('motion',0)")
	exec(`CREATE TABLE node_capabilities (node_id VARCHAR(64), capability VARCHAR(64), capacity INT, PRIMARY KEY (node_id, capability)) ENGINE=InnoDB`)
	// Camera 8 is eligible but already owned; 9 is paused and must not even be claimed.
	exec(`INSERT INTO cams (id,owner,enabled,port,username,password,updated_at,added_at,motion_paused)
		VALUES (8,1,1,0,'','',1,1,0),(9,1,1,0,'','',1,1,1)`)
	exec(`INSERT INTO push_settings (user_id,device_type,device_id,motion_detection_enabled,created_at,updated_at)
		VALUES (1,'cams',8,1,1,1),(1,'cams',9,1,1,1)`)
	exec("INSERT INTO assignments (`function`,resource_id,owner_node_id,holder,generation,expires_at) VALUES ('motion',8,'peer','other',1,UNIX_TIMESTAMP()+120)")
	node := runtime.NodeConfig{IdentityPath: filepath.Join(t.TempDir(), "identity"), NodeID: "node",
		Advertisement:     store.ClusterNodeAdvertisement{Version: "test", Capabilities: map[string]bool{"motion": true}},
		HeartbeatInterval: time.Second, WriteTimeout: time.Second, ReconcileInterval: 50 * time.Millisecond, SnapshotTimeout: time.Second,
		TTL: 8 * time.Second, RenewInterval: time.Second, StopTimeout: time.Second}
	repo := store.Store{DB: db}
	runs := 0
	for _, tc := range []struct {
		name string
		want error
	}{{"cancel", context.Canceled}, {"lease_loss", worker.ErrLeaseLost}} {
		t.Run(tc.name, func(t *testing.T) {
			runs++ // Only count selected subtests sharing this database.
			f := &fixture{frameLimit: 3}
			cfg := f.config(t)
			pending := make(chan store.ClusterLease, 1)
			cfg.Detector = pendingDetector{cfg.Detector, pending}
			cfg.Store = nil
			writes := 0
			cfg.WriteFrame = func(ctx context.Context, id int64, d store.MotionDetection, _ motion.Frame) (store.MotionWriteResult, error) {
				writes++
				lease, _ := worker.CurrentLease(ctx)
				return repo.PersistLeasedMotionDetection(ctx, id, d, lease)
			}
			var manager motion.Manager
			factory, err := NewFactory(node.NodeID, &manager, map[int64]motion.Config{7: cfg, 8: cfg, 9: cfg})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			done := make(chan struct{})
			var result error
			go func() {
				defer close(done)
				result = runtime.RunNode(ctx, db, node, map[string]runtime.Factory{"motion": factory})
			}()
			defer func() {
				cancel()
				select {
				case <-done:
				case <-time.After(4 * time.Second):
					t.Error("node did not exit")
				}
			}()
			var lease store.ClusterLease
			select {
			case lease = <-pending:
			case <-done:
				t.Fatalf("early node exit: %v", result)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if lease.Function != "motion" || lease.ResourceID != 7 || lease.OwnerNodeID != node.NodeID || lease.Holder == "" || lease.Generation != int64(runs) {
				t.Fatalf("unexpected worker lease: %+v", lease)
			}
			const key = " WHERE `function`='motion' AND resource_id=7"
			var live bool
			err = db.QueryRowContext(ctx, "SELECT owner_node_id=? AND holder=? AND generation=? AND expires_at>UNIX_TIMESTAMP() FROM assignments"+key, node.NodeID, lease.Holder, lease.Generation).Scan(&live)
			if err != nil || !live {
				t.Fatalf("lease not live: %+v %v", lease, err)
			}
			if tc.want == context.Canceled {
				cancel()
			} else {
				if _, err := db.ExecContext(ctx, "UPDATE assignments SET owner_node_id='peer',holder='replacement',generation=generation+1"+key); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("node did not join motion worker")
			}
			if !errors.Is(result, tc.want) {
				t.Fatalf("node returned %v, want %v", result, tc.want)
			}
			status, ok := manager.Status(7)
			if !ok || status.Running || status.Err != context.Canceled || f.opens != 1 || f.closes != 1 || writes != 1 {
				t.Fatalf("status=%+v opens=%d closes=%d writes=%d", status, f.opens, f.closes, writes)
			}
			for _, id := range []int64{8, 9} {
				if _, ok := manager.Status(id); ok {
					t.Errorf("unexpected session for camera %d", id)
				}
			}
			var intact bool
			condition := "owner_node_id IS NULL AND holder IS NULL AND expires_at=0 AND generation=?"
			if tc.want == worker.ErrLeaseLost {
				condition = "owner_node_id='peer' AND holder='replacement' AND generation=?+1"
			}
			err = db.QueryRowContext(t.Context(), "SELECT "+condition+" FROM assignments"+key, lease.Generation).Scan(&intact)
			if err != nil || !intact {
				t.Fatalf("wrong assignment after stop: %v", err)
			}
			var events, assigned int
			err = db.QueryRowContext(t.Context(), `SELECT (SELECT COUNT(*) FROM motion_events WHERE cam_id=7 AND object_type='person'),(SELECT COUNT(*) FROM assignments)`).Scan(&events, &assigned)
			if err != nil || events != runs || assigned != 2 {
				t.Fatalf("events=%d assignments=%d err=%v", events, assigned, err)
			}
		})
	}
}
