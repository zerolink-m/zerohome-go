//go:build linux && staging_media

package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/go-sql-driver/mysql"
	"github.com/zerolink-m/zerohome-go/internal/httpapi"
	"github.com/zerolink-m/zerohome-go/internal/store"
	"golang.org/x/sys/unix"
)

const stagingCLIDB = "staging_cli_media"

// Validate the activation before adopting fd 3 without opening files or
// initializing Go's network poller. Verify the actual filesystem after adoption.
func validateStagingCLIConfig(host, port, dsn, cameraID, scratch string) (*stagingCLIConfig, error) {
	if host != "127.0.0.1" || port != "0" {
		return nil, errors.New("CLI media staging requires HOST=127.0.0.1 and PORT=0")
	}
	id, err := strconv.ParseInt(cameraID, 10, 64)
	if err != nil || id < 1 || strconv.FormatInt(id, 10) != cameraID {
		return nil, errors.New("CLI media staging requires a positive decimal camera ID")
	}
	if !filepath.IsAbs(scratch) || filepath.Clean(scratch) != scratch || scratch == "/" || strings.ContainsAny(scratch, "\x00\r\n") {
		return nil, errors.New("CLI media staging requires a clean absolute scratch path")
	}
	for _, key := range []string{
		"ZEROHOME_ALLOW_QUIESCENT_CAMERA_DELETE", "ZEROHOME_ALLOW_QUIESCENT_USER_DELETE", switchDeleteEnv,
		"ZEROHOME_TRUST_PROXY_REAL_IP", "ZEROHOME_ENABLE_ICE_CONFIG",
	} {
		if value := os.Getenv(key); value != "" && value != "0" {
			return nil, errors.New("CLI media staging disallows opt-in " + key)
		}
	}
	for _, key := range []string{recordingRootEnv, "ZEROHOME_LEGACY_SESSION_SECRET", "ZEROHOME_LEGACY_SESSION_ALGORITHM"} {
		if os.Getenv(key) != "" {
			return nil, errors.New("CLI media staging disallows configuration " + key)
		}
	}

	socket := filepath.Join(scratch, "mysql.sock")
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil || cfg.User != stagingCLIDB || cfg.Passwd == "" || cfg.Net != "unix" || cfg.Addr != socket || cfg.DBName != stagingCLIDB ||
		dsn != stagingCLIDB+":"+cfg.Passwd+"@unix("+socket+")/"+stagingCLIDB {
		return nil, errors.New("CLI media staging requires the scratch Unix socket and staging_cli_media account and schema without DSN options")
	}
	return &stagingCLIConfig{cameraID: id, socket: socket, dataDir: filepath.Join(scratch, "data")}, nil
}

func checkStagingCLIScratch(config *stagingCLIConfig) error {
	uid := os.Geteuid()
	if uid == 0 {
		return errors.New("CLI media staging must run unprivileged")
	}
	return checkStagingCLIScratchOwner(config, uint32(uid))
}

func checkStagingCLIScratchOwner(config *stagingCLIConfig, uid uint32) error {
	scratch := filepath.Dir(config.socket)
	if real, err := filepath.EvalSymlinks(scratch); err != nil || real != scratch {
		return errors.New("CLI media staging requires a canonical scratch directory")
	}
	for _, entry := range []struct {
		path string
		kind os.FileMode
	}{
		{scratch, os.ModeDir}, {config.dataDir, os.ModeDir}, {config.socket, os.ModeSocket},
	} {
		info, err := os.Lstat(entry.path)
		if err != nil || info.Mode().Type() != entry.kind || info.Sys().(*syscall.Stat_t).Uid != uid ||
			(entry.kind == os.ModeDir && info.Mode().Perm() != 0o700) {
			return errors.New("CLI media staging requires private owned scratch and MySQL data directories and a local socket")
		}
	}
	return nil
}

func reportStagingCLIReady(addr string) error {
	const fd = 1 // The supervisor supplies a dedicated stdout pipe.
	var stat unix.Stat_t
	link, err := os.Readlink("/proc/self/fd/1")
	if err != nil || !strings.HasPrefix(link, "pipe:[") || unix.Fstat(fd, &stat) != nil ||
		stat.Mode&unix.S_IFMT != unix.S_IFIFO || unix.SetNonblock(fd, true) != nil {
		return errors.New("CLI media staging requires a supervisor readiness pipe on stdout")
	}
	// The fixed record is well below PIPE_BUF, and the nonblocking write
	// fails instead of waiting for a stalled or absent supervisor.
	record := []byte("READY " + addr + "\n")
	if n, err := unix.Write(fd, record); err != nil || n != len(record) {
		return errors.New("CLI media staging could not report readiness")
	}
	return nil
}

type stagingCLIPipe struct{ *httpapi.CLIMediaPipe }

func startStagingCLI(config *stagingCLIConfig) (stagingCLIRuntime, error) {
	pipe, err := httpapi.StartCLIMediaPipe(context.Background(), config.cameraID)
	if err != nil {
		return nil, errors.New("CLI media staging could not adopt the inherited read pipe")
	}
	return stagingCLIPipe{pipe}, nil
}

func (p stagingCLIPipe) newHandler(version string, repo store.Store, auth httpapi.AuthConfig, media httpapi.MediaConfig) (http.Handler, error) {
	return httpapi.NewWithAccountsAndCLIMediaPipe(version, repo, auth, media, p.CLIMediaPipe)
}
