package httpapi

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/runtime"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

func TestCameraMotionControlRunNodeMySQL(t *testing.T) {
	f := newMotionControlFixture(t)
	f.enable(true)
	f.exec(`INSERT INTO push_settings (user_id,device_type,device_id,motion_detection_enabled,created_at,updated_at)
		VALUES (7,'cams',10,1,1,1)`)
	f.exec(`CREATE TABLE nodes (node_id VARCHAR(64) PRIMARY KEY, started_at BIGINT NOT NULL, heartbeat_at BIGINT NOT NULL, capabilities JSON, configuration JSON, version VARCHAR(64), address VARCHAR(255)) ENGINE=InnoDB`)
	f.exec(`CREATE TABLE node_capabilities (node_id VARCHAR(64), capability VARCHAR(64), capacity INT, PRIMARY KEY (node_id, capability)) ENGINE=InnoDB`)
	f.exec("CREATE TABLE camera_assignment_locks (`function` VARCHAR(32) PRIMARY KEY, sequence BIGINT NOT NULL) ENGINE=InnoDB")
	f.exec("INSERT INTO camera_assignment_locks VALUES ('motion',0)")

	node := runtime.NodeConfig{IdentityPath: filepath.Join(t.TempDir(), "identity"), NodeID: "node",
		Advertisement:     store.ClusterNodeAdvertisement{Version: "test", Capabilities: map[string]bool{"motion": true}},
		HeartbeatInterval: time.Second, WriteTimeout: time.Second, ReconcileInterval: 50 * time.Millisecond, SnapshotTimeout: time.Second,
		TTL: 8 * time.Second, RenewInterval: time.Second, StopTimeout: time.Second}
	var starts, active atomic.Int32
	started := make(chan store.ClusterLease, 2)
	factory := func(_ context.Context, lease store.ClusterLease) (func(context.Context) error, error) {
		return func(ctx context.Context) error {
			concurrent := active.Add(1)
			defer active.Add(-1)
			if starts.Add(1) > 2 || concurrent != 1 {
				return errors.New("duplicate motion execution")
			}
			started <- lease
			<-ctx.Done()
			return ctx.Err()
		}, nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	done := make(chan struct{})
	var result error
	go func() {
		defer close(done)
		result = runtime.RunNode(ctx, f.db, node, map[string]runtime.Factory{"motion": factory})
	}()
	defer func() {
		cancel()
		select {
		case <-done:
			if !errors.Is(result, context.Canceled) || starts.Load() != 2 || active.Load() != 0 {
				t.Errorf("node exit: %v, starts=%d active=%d", result, starts.Load(), active.Load())
			}
		case <-time.After(4 * time.Second):
			t.Error("node did not exit")
		}
	}()
	waitStart := func(generation int64) store.ClusterLease {
		t.Helper()
		select {
		case l := <-started:
			if l.Function != "motion" || l.ResourceID != 10 || l.OwnerNodeID != node.NodeID || l.Holder == "" || l.Generation != generation {
				t.Fatalf("unexpected lease: %+v, want generation %d", l, generation)
			}
			return l
		case <-done:
			t.Fatalf("early node exit: %v", result)
		case <-ctx.Done():
			t.Fatalf("waiting for generation %d: %v", generation, ctx.Err())
		}
		return store.ClusterLease{}
	}
	// Observe a real renewal across multiple reconciliations, or an explicit
	// release (not just cancellation of the task or expiry of its lease).
	waitAssignment := func(l store.ClusterLease, released bool) {
		t.Helper()
		condition := "owner_node_id=? AND holder=? AND expires_at>? AND expires_at>UNIX_TIMESTAMP()"
		args := []any{l.Generation, l.OwnerNodeID, l.Holder, l.ExpiresAt}
		wantActive := int32(1)
		if released {
			condition = "owner_node_id IS NULL AND holder IS NULL AND expires_at=0"
			args = args[:1]
			wantActive = 0
		}
		for {
			var ok bool
			err := f.db.QueryRowContext(ctx, "SELECT generation=? AND ("+condition+") IS TRUE FROM assignments WHERE `function`='motion' AND resource_id=10", args...).Scan(&ok)
			if err != nil {
				t.Fatal(err)
			}
			if ok {
				if active.Load() != wantActive || int64(starts.Load()) != l.Generation {
					t.Fatalf("generation %d released=%t starts=%d active=%d", l.Generation, released, starts.Load(), active.Load())
				}
				return
			}
			select {
			case <-done:
				t.Fatalf("early node exit: %v", result)
			case <-ctx.Done():
				t.Fatalf("waiting for generation %d released=%t: %v", l.Generation, released, ctx.Err())
			case <-time.After(20 * time.Millisecond):
			}
		}
	}

	first := waitStart(1)
	f.request("stop", f.guest, 404, "215", false, 0)
	waitAssignment(first, false)
	f.request("stop", f.owner, 200, "000", true, 1)
	waitAssignment(first, true)
	f.request("stop", f.owner, 200, "000", true, 1)
	f.request("start", f.guest, 404, "215", true, 1)
	waitAssignment(first, true)
	f.request("start", f.owner, 200, "000", false, 2)
	second := waitStart(2)
	f.request("start", f.owner, 200, "000", false, 2)
	waitAssignment(second, false)
}
