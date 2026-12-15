package main

import (
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/identity"
	"github.com/zerolink-m/zerohome-go/internal/cluster/runtime"
	"github.com/zerolink-m/zerohome-go/internal/httpapi"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const (
	recordingClusterEnv  = "ZEROHOME_CLUSTER_RECORDING"
	recordingBindingsEnv = "ZEROHOME_CLUSTER_RECORDING_BINDINGS"
)

var errRecordingCluster = errors.New("cluster recording unavailable; check mode, private directories, inherited pipes, database and authorizations")

type recordingCluster struct {
	node      runtime.NodeConfig
	root, dsn string
	ids       []int64 // binding order is significant: trusted raw fMP4 inputs on fd 3, 4, ...
	owners    map[int64]int64
}

func dispatchRecordingCluster(env []string, notifications bool) (bool, error) {
	c, err := recordingClusterConfig(env)
	if err != nil {
		return true, err
	}
	if c == nil {
		return false, nil
	}
	if notifications {
		return true, errRecordingCluster
	}
	return true, startRecordingCluster(*c)
}

// Standalone node, never an HTTP media worker. No camera, pipe, root, or
// database setting alone may activate recording.
func recordingClusterConfig(env []string) (*recordingCluster, error) {
	values := map[string]string{}
	invalid, requested := false, false
	for _, entry := range env {
		k, v, _ := strings.Cut(entry, "=")
		if !strings.HasPrefix(k, "ZEROHOME_") {
			continue
		}
		if strings.HasPrefix(k, recordingClusterEnv) {
			requested = true
		}
		if _, ok := values[k]; ok {
			invalid = true
		}
		values[k] = v
		switch k {
		case recordingClusterEnv, recordingBindingsEnv, recordingRootEnv, clusterIdentityEnv, clusterNodeEnv, "ZEROHOME_MYSQL_DSN", "ZEROHOME_APP_VERSION":
		default:
			invalid = true
		}
	}
	if !requested {
		return nil, nil
	}
	if invalid || values[recordingClusterEnv] != "leased-pipe-v1" {
		return nil, errRecordingCluster
	}
	root, err := store.ResolveRecordingRoot(values[recordingRootEnv])
	if err != nil || root == "" || root != values[recordingRootEnv] || values["ZEROHOME_MYSQL_DSN"] == "" || !identity.ValidPath(values[clusterIdentityEnv]) {
		return nil, errRecordingCluster
	}
	version := values["ZEROHOME_APP_VERSION"]
	if version == "" {
		version = httpapi.BaselineVersion
	}
	node := runtime.NodeConfig{IdentityPath: values[clusterIdentityEnv], NodeID: values[clusterNodeEnv],
		Advertisement:     store.ClusterNodeAdvertisement{Version: version, Capabilities: map[string]bool{"ingest": true}},
		HeartbeatInterval: 5 * time.Second, WriteTimeout: 3 * time.Second, ReconcileInterval: time.Second, SnapshotTimeout: 3 * time.Second, TTL: 30 * time.Second, RenewInterval: 10 * time.Second, StopTimeout: 8 * time.Second}
	if node.Advertisement.Validate(node.NodeID) != nil {
		return nil, errRecordingCluster
	}
	c := &recordingCluster{node: node, root: root, dsn: values["ZEROHOME_MYSQL_DSN"], owners: map[int64]int64{}}
	for pair := range strings.SplitSeq(values[recordingBindingsEnv], ",") {
		a, b, _ := strings.Cut(pair, ":")
		id, e1 := strconv.ParseUint(a, 10, 32)
		owner, e2 := strconv.ParseInt(b, 10, 64)
		if e1 != nil || e2 != nil || id == 0 || owner <= 0 || strconv.FormatUint(id, 10) != a || strconv.FormatInt(owner, 10) != b || c.owners[int64(id)] != 0 || len(c.ids) >= 16 {
			return nil, errRecordingCluster
		}
		c.ids = append(c.ids, int64(id))
		c.owners[int64(id)] = owner
	}
	return c, nil
}
