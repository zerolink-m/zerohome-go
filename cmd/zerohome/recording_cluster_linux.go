package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/zerolink-m/zerohome-go/internal/cluster/camera"
	"github.com/zerolink-m/zerohome-go/internal/cluster/runtime"
	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/recorder"
	"github.com/zerolink-m/zerohome-go/internal/store"
	"golang.org/x/sys/unix"
)

// The trusted launcher supplies one exclusive anonymous pipe per binding,
// including the initialization segment. Reject aliases (including stdio or
// a retained writer) before changing any flags or initializing the poller.
func recordingPipes(first, count int) ([]*os.File, error) {
	seen := map[uint64]bool{}
	for fd := first; fd < first+count; fd++ {
		var st unix.Stat_t
		var fs unix.Statfs_t
		flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
		if err != nil || flags&(unix.O_ACCMODE|unix.O_PATH|unix.O_DIRECT) != unix.O_RDONLY || unix.Fstat(fd, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFIFO || unix.Fstatfs(fd, &fs) != nil || fs.Type != unix.PIPEFS_MAGIC || seen[st.Ino] {
			return nil, errRecordingCluster
		}
		seen[st.Ino] = true
	}
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return nil, errRecordingCluster
	}
	for _, entry := range entries {
		fd, err := strconv.Atoi(entry.Name())
		if err != nil {
			return nil, errRecordingCluster
		}
		if fd >= first && fd < first+count {
			continue
		}
		var st unix.Stat_t
		if err := unix.Fstat(fd, &st); err == unix.EBADF {
			continue
		} else if err != nil || (st.Mode&unix.S_IFMT == unix.S_IFIFO && seen[st.Ino]) {
			return nil, errRecordingCluster
		}
	}
	var pipes []*os.File
	for fd := first; fd < first+count; fd++ {
		fderr := unix.SetNonblock(fd, true)
		_, execerr := unix.FcntlInt(uintptr(fd), unix.F_SETFD, unix.FD_CLOEXEC)
		f := os.NewFile(uintptr(fd), "cluster-fmp4")
		pipes = append(pipes, f)
		if fderr != nil || execerr != nil || f.SetReadDeadline(time.Time{}) != nil {
			closeRecordingPipes(pipes)
			return nil, errRecordingCluster
		}
	}
	return pipes, nil
}

func closeRecordingPipes(pipes []*os.File) {
	for _, p := range pipes {
		_ = p.Close()
	}
}

// Never splice a leftover byte stream into a later lease. Cancellation,
// end of input, a stalled writer or a parser failure requires fresh pipes.
func recordingSource(pipe *os.File) camera.Source {
	var used atomic.Bool
	return func(ctx context.Context, h *ingest.Hub, gen uint64) error {
		if !used.CompareAndSwap(false, true) {
			return errRecordingCluster
		}
		defer pipe.Close()
		stop := context.AfterFunc(ctx, func() { _ = pipe.Close() })
		defer stop()
		buf := make([]byte, 32<<10)
		for ctx.Err() == nil {
			if pipe.SetReadDeadline(time.Now().Add(15*time.Second)) != nil {
				break
			}
			n, err := pipe.Read(buf)
			if err != nil || n == 0 || ctx.Err() != nil || h.Feed(gen, buf[:n]) != nil {
				break
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errRecordingCluster
	}
}

func startRecordingCluster(c recordingCluster) error {
	cfg, err := mysql.ParseDSN(c.dsn)
	if err != nil || cfg.DBName == "" {
		return errRecordingCluster
	}
	cfg.Timeout, cfg.ReadTimeout, cfg.WriteTimeout = 3*time.Second, 5*time.Second, 5*time.Second
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		return errRecordingCluster
	}
	pipes, err := recordingPipes(3, len(c.ids))
	if err != nil {
		return errRecordingCluster
	}
	defer closeRecordingPipes(pipes)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	db := sql.OpenDB(connector)
	defer db.Close()
	db.SetMaxOpenConns(32)
	return runRecordingCluster(ctx, db, c, pipes)
}

// The operator owns and keeps the private tree stable throughout the run.
func privateRecordingDir(path string) bool {
	fd, err := unix.Openat2(unix.AT_FDCWD, path, &unix.OpenHow{Flags: unix.O_DIRECTORY | unix.O_CLOEXEC | unix.O_RDONLY, Resolve: unix.RESOLVE_NO_SYMLINKS})
	if err != nil {
		return false
	}
	defer unix.Close(fd)
	var st unix.Stat_t
	return unix.Fstat(fd, &st) == nil && int(st.Uid) == os.Geteuid() && st.Mode&0777 == 0700
}

// No DB path is used to open files. Lock the camera and owner together at
// publication, including any wait in the assignment's expiry check.
func (c recordingCluster) authorize(ctx context.Context, tx *sql.Tx, lease store.ClusterLease) error {
	id := lease.ResourceID
	if lease.Function != "ingest" || lease.OwnerNodeID != c.node.NodeID || c.owners[id] <= 0 {
		return errRecordingCluster
	}
	var path string
	var cameraID, ownerID int64
	err := tx.QueryRowContext(ctx, `SELECT c.id, c.owner, JSON_UNQUOTE(JSON_EXTRACT(c.record_metadata,'$.local.path'))
 FROM cams c JOIN users u ON u.id=c.owner
 WHERE c.id=? AND c.owner=? AND c.enabled=1 AND c.connection_resource_id IS NULL AND LENGTH(c.address)>0
 AND c.record=1 AND CAST(c.record_type AS BINARY)='local' AND u.allowrecord=1
 AND JSON_TYPE(JSON_EXTRACT(c.record_metadata,'$.local.path'))='STRING'
 AND EXISTS (SELECT 1 FROM global_settings WHERE CAST(`+"`key`"+` AS BINARY)='CLUSTER_ENABLED' AND CAST(value AS BINARY)='true' FOR SHARE)
 FOR SHARE`, id, c.owners[id]).Scan(&cameraID, &ownerID, &path)
	if err != nil || cameraID != id || ownerID != c.owners[id] || !store.MatchesCameraRecordingDirectory(c.root, id, path) {
		return errRecordingCluster
	}
	return nil
}

func (c recordingCluster) admitted(ctx context.Context, db *sql.DB, lease store.ClusterLease) bool {
	op, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	tx, err := db.BeginTx(op, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false
	}
	defer tx.Rollback()
	return c.authorize(op, tx, lease) == nil && op.Err() == nil
}

// RunNode selects all local ingest cameras. Refuse an incomplete allowlist
// instead of displacing other workers for cameras we cannot serve.
func (c recordingCluster) preflight(ctx context.Context, db *sql.DB) bool {
	op, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	ids, err := (store.Store{DB: db}).ClusterCameraIDs(op, c.node.Advertisement.Capabilities)
	if err != nil || len(ids["ingest"]) != len(c.ids) {
		return false
	}
	for _, id := range ids["ingest"] {
		if !c.admitted(op, db, store.ClusterLease{Function: "ingest", ResourceID: id, OwnerNodeID: c.node.NodeID}) {
			return false
		}
	}
	return true
}

func runRecordingCluster(parent context.Context, db *sql.DB, c recordingCluster, pipes []*os.File) error {
	if db == nil || len(pipes) != len(c.ids) || !privateRecordingDir(c.root) {
		return errRecordingCluster
	}
	configs := map[int64]camera.Config{}
	for i, id := range c.ids {
		if !privateRecordingDir(filepath.Join(c.root, strconv.FormatInt(id, 10))) {
			return errRecordingCluster
		}
		configs[id] = camera.Config{Hub: ingest.New(0, 0), Record: true, Source: recordingSource(pipes[i])}
	}
	factory, err := camera.NewFactory(c.node.NodeID, c.root, configs, recorder.Rotation{TargetDuration: time.Minute, MaxClips: 1024, MaxBytes: recorder.MaxInputBytes}, 3*time.Second)
	if err != nil {
		return errRecordingCluster
	}
	unlock, err := lockClusterDirectory(c.node.IdentityPath)
	if err != nil {
		return errRecordingCluster
	}
	defer unlock()
	op, stop := context.WithTimeout(parent, 5*time.Second)
	defer stop()
	conn, err := db.Conn(op)
	if err != nil {
		return errRecordingCluster
	}
	defer func() { _ = conn.Raw(func(any) error { return driver.ErrBadConn }); _ = conn.Close() }()
	name := fmt.Sprintf("%x", sha256.Sum256([]byte("zerohome-node:"+c.node.NodeID)))
	var revision string
	if conn.QueryRowContext(op, `SELECT IF(COUNT(*)=1,MIN(version_num),'') FROM alembic_version`).Scan(&revision) != nil || revision != supportedRevision || !checkClusterSession(op, conn, name, true) || !c.preflight(op, db) {
		return errRecordingCluster
	}
	stop()
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	c.node.IngestCheck = c.authorize
	guarded := func(start context.Context, l store.ClusterLease) (func(context.Context) error, error) {
		if runtime.IngestFence(start) == nil || c.owners[l.ResourceID] == 0 {
			return nil, errRecordingCluster
		}
		task, err := factory(start, l)
		if err != nil {
			return nil, err
		}
		return func(work context.Context) error {
			if current, ok := worker.CurrentLease(work); !ok || current != l || !checkClusterSession(work, conn, name, false) || !c.admitted(work, db, l) {
				if work.Err() != nil {
					return work.Err()
				}
				return errRecordingCluster
			}
			return task(work)
		}, nil
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(c.node.ReconcileInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if !checkClusterSession(ctx, conn, name, false) || !c.preflight(ctx, db) {
					cancel(errRecordingCluster)
					return
				}
			}
		}
	}()
	err = runtime.RunNode(ctx, db, c.node, map[string]runtime.Factory{"ingest": guarded})
	cancel(nil)
	<-done
	if context.Cause(ctx) == errRecordingCluster || parent.Err() == nil || !onlyCancellation(err, parent.Err()) {
		return errRecordingCluster
	}
	return nil
}
