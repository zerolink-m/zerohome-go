package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/connections"
	"github.com/zerolink-m/zerohome-go/internal/cluster/identity"
	"github.com/zerolink-m/zerohome-go/internal/cluster/runtime"
	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/httpapi"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const (
	clusterSyncEnv     = "ZEROHOME_CLUSTER_CONNECTION_SYNC"
	clusterBindingsEnv = "ZEROHOME_CLUSTER_CONNECTION_BINDINGS"
	clusterIdentityEnv = "ZEROHOME_NODE_IDENTITY_PATH"
	clusterNodeEnv     = "ZEROHOME_NODE_ID"
)

var errClusterSync = errors.New("cluster connection sync unavailable; check cluster settings, identity and database")

type connectionCluster struct {
	node     runtime.NodeConfig
	approved map[int64]int64
}

// Only the explicit leased-v1 mode activates the node. Bindings are a comma
// separated list of canonical positive decimal connectionID:ownerID pairs.
func connectionClusterConfig(env []string) (*connectionCluster, error) {
	values := make(map[string]string)
	incompatible := false
	for _, entry := range env {
		name, value, _ := strings.Cut(entry, "=")
		switch name {
		case clusterSyncEnv, clusterBindingsEnv, clusterIdentityEnv, clusterNodeEnv, "ZEROHOME_MYSQL_DSN", "ZEROHOME_CONNECTION_KEY_HEX", "ZEROHOME_APP_VERSION":
			if _, ok := values[name]; ok {
				incompatible = true
			}
			values[name] = value
		case tuyaSyncEnv, telegramEnv, "ZEROHOME_ENABLE_SESSION_CLEANUP", notifyCleanupEnv, cameraMotionControlEnv, "ZEROHOME_ENABLE_ICE_CONFIG":
			if value != "" && value != "0" {
				incompatible = true
			}
		default:
			for _, prefix := range []string{"ZEROHOME_CLUSTER", "ZEROHOME_NODE_", "ZEROHOME_STAGING_", "ZEROHOME_MEDIA_", "ZEROHOME_RECORDING_", "ZEROHOME_MOTION_", "ZEROHOME_ALLOW_QUIESCENT_", "ZEROHOME_TUYA_", "ZEROHOME_TELEGRAM_"} {
				if strings.HasPrefix(name, prefix) {
					incompatible = true
				}
			}
		}
	}
	invalid := errors.New("invalid or conflicting cluster connection sync configuration")
	switch values[clusterSyncEnv] {
	case "", "0":
		if _, ok := values[clusterBindingsEnv]; ok {
			return nil, invalid
		}
		return nil, nil
	case "leased-v1":
	default:
		return nil, invalid
	}
	if incompatible || values["ZEROHOME_MYSQL_DSN"] == "" || !identity.ValidPath(values[clusterIdentityEnv]) {
		return nil, invalid
	}
	if err := validateTuyaKey(values["ZEROHOME_CONNECTION_KEY_HEX"]); err != nil {
		return nil, err
	}
	version := values["ZEROHOME_APP_VERSION"]
	if version == "" {
		version = httpapi.BaselineVersion
	}
	node := runtime.NodeConfig{IdentityPath: values[clusterIdentityEnv], NodeID: values[clusterNodeEnv],
		Advertisement:     store.ClusterNodeAdvertisement{Version: version, Capabilities: map[string]bool{"connection_sync": true}},
		HeartbeatInterval: 5 * time.Second, WriteTimeout: 3 * time.Second, ReconcileInterval: time.Second, SnapshotTimeout: 3 * time.Second, TTL: 30 * time.Second, RenewInterval: 10 * time.Second, StopTimeout: 8 * time.Second}
	if node.Advertisement.Validate(node.NodeID) != nil {
		return nil, invalid
	}
	approved := make(map[int64]int64)
	for pair := range strings.SplitSeq(values[clusterBindingsEnv], ",") {
		a, b, _ := strings.Cut(pair, ":")
		id, e1 := strconv.ParseInt(a, 10, 64)
		owner, e2 := strconv.ParseInt(b, 10, 64)
		if e1 != nil || e2 != nil || id <= 0 || owner <= 0 || approved[id] != 0 || strconv.FormatInt(id, 10) != a || strconv.FormatInt(owner, 10) != b {
			return nil, invalid
		}
		approved[id] = owner
	}
	return &connectionCluster{node, approved}, nil
}

// A server-side session lock also excludes a second identity directory or
// host claiming the same node. Never return this session to the pool.
func checkClusterSession(ctx context.Context, conn *sql.Conn, name string, acquire bool) bool {
	op, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	query := "SELECT IS_USED_LOCK(?) = CONNECTION_ID()"
	if acquire {
		query = "SELECT GET_LOCK(?,0)"
	}
	var ok bool
	if conn.QueryRowContext(op, query, name).Scan(&ok) != nil || !ok {
		return false
	}
	var mode string
	return conn.QueryRowContext(op, "SELECT value FROM global_settings WHERE CAST(`key` AS BINARY)='CLUSTER_ENABLED'").Scan(&mode) == nil && mode == "true"
}

// Standby nodes stay unready. A confirmed task is not a claim that the
// provider is reachable or that an inventory sweep has succeeded.
type connectionReadiness struct {
	active atomic.Pointer[context.Context]
}

func (r *connectionReadiness) ready() bool {
	work := r.active.Load()
	if work == nil {
		return false
	}
	_, ok := worker.CurrentLease(*work)
	return ok
}

// RunNode bounds its stop confirmation. Keep an independent barrier for the
// actual provider task so even a timed-out stop cannot outlive the service DB.
func runConnectionCluster(parent context.Context, db *sql.DB, cfg connectionCluster, transport func() tuyaTransport, serve func(context.Context, startupReadiness) error) error {
	if parent.Err() != nil {
		return nil
	}
	if db == nil {
		return errClusterSync
	}
	unlock, err := lockClusterDirectory(cfg.node.IdentityPath)
	if err != nil {
		return errClusterSync
	}
	defer unlock()
	op, stop := context.WithTimeout(parent, 5*time.Second)
	conn, err := db.Conn(op)
	stop()
	if err != nil {
		return errClusterSync
	}
	defer func() { _ = conn.Raw(func(any) error { return driver.ErrBadConn }); _ = conn.Close() }()
	name := fmt.Sprintf("%x", sha256.Sum256([]byte("zerohome-node:"+cfg.node.NodeID)))
	if !checkClusterSession(parent, conn, name, true) {
		return errClusterSync
	}
	cloud := transport()
	defer cloud.closeIdleConnections()
	factory, err := connections.NewFactory(cfg.node.NodeID, store.ConnectionSync{Store: store.Store{DB: db}, Transport: cloud}, cfg.approved, 5*time.Minute)
	if err != nil {
		return errClusterSync
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	var taskRunning sync.Mutex
	var ready connectionReadiness
	tracked := func(start context.Context, lease store.ClusterLease) (func(context.Context) error, error) {
		task, err := factory(start, lease)
		if err != nil {
			return nil, err
		}
		return func(work context.Context) error {
			taskRunning.Lock()
			defer taskRunning.Unlock()
			if ctx.Err() != nil || work.Err() != nil {
				return context.Canceled
			}
			// A standby may have waited arbitrarily long since registration.
			if !checkClusterSession(work, conn, name, false) {
				if work.Err() != nil {
					return work.Err()
				}
				return errClusterSync
			}
			ready.active.Store(&work)
			defer ready.active.Store(nil)
			return task(work)
		}, nil
	}
	nodeDone := make(chan error, 1)
	go func() {
		err := runtime.RunNode(ctx, db, cfg.node, map[string]runtime.Factory{"connection_sync": tracked})
		cancel()
		nodeDone <- err
	}()
	guardDone := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(cfg.node.HeartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				guardDone <- nil
				return
			case <-ticker.C:
				if !checkClusterSession(ctx, conn, name, false) && ctx.Err() == nil {
					cancel()
					guardDone <- errClusterSync
					return
				}
			}
		}
	}()
	serveErr := serve(ctx, &ready)
	cancel()
	nodeErr, guardErr := <-nodeDone, <-guardDone
	taskRunning.Lock() // join; late tasks see the canceled context
	taskRunning.Unlock()
	if guardErr != nil || !onlyCancellation(nodeErr, ctx.Err()) || serveErr != nil {
		return errClusterSync
	}
	return nil
}
