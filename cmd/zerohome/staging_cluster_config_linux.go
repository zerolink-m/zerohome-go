//go:build linux && staging_cluster

package main

import (
	"errors"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/go-sql-driver/mysql"
	"golang.org/x/sys/unix"
)

const (
	stagingClusterDB   = "staging_cli_cluster"
	stagingClusterAddr = "127.0.0.1:0"
)

type stagingClusterConfig struct {
	scratch, socket, dataDir string
	node, identity           string
	version                  string
	mysql                    *mysql.Config
}

func parseStagingClusterConfig(env []string) (*stagingClusterConfig, error) {
	values := make(map[string]string)
	for _, entry := range env {
		key, value, _ := strings.Cut(entry, "=")
		switch key {
		case stagingClusterEnableEnv, stagingClusterScratchEnv, stagingClusterNodeEnv,
			"ZEROHOME_MYSQL_DSN", "ZEROHOME_APP_VERSION", "HOST", "PORT":
			values[key] = value
		case stagingCLIEnableEnv, stagingCLIScratchEnv, stagingCLICameraEnv:
			return nil, errors.New("CLI cluster staging conflicts with CLI media staging configuration")
		default:
			if strings.HasPrefix(key, "ZEROHOME_") {
				return nil, errors.New("CLI cluster staging disallows unexpected ZEROHOME_ configuration")
			}
		}
	}
	scratch, node := values[stagingClusterScratchEnv], values[stagingClusterNodeEnv]
	if values[stagingClusterEnableEnv] != "1" || scratch == "" || node == "" {
		return nil, errors.New("CLI cluster staging requires explicit activation, scratch directory and node slot")
	}
	if node != "node-a" && node != "node-b" {
		return nil, errors.New("CLI cluster staging requires node-a or node-b")
	}
	if values["HOST"] != "127.0.0.1" || values["PORT"] != "0" {
		return nil, errors.New("CLI cluster staging requires HOST=127.0.0.1 and PORT=0")
	}
	socket := filepath.Join(scratch, "mysql.sock")
	if !filepath.IsAbs(scratch) || filepath.Clean(scratch) != scratch || scratch == "/" ||
		!utf8.ValidString(scratch) || strings.ContainsFunc(scratch, unicode.IsControl) || len(socket) >= len(unix.RawSockaddrUnix{}.Path) {
		return nil, errors.New("CLI cluster staging requires a short, clean absolute scratch path without control characters")
	}

	dsn := values["ZEROHOME_MYSQL_DSN"]
	parsed, err := mysql.ParseDSN(dsn)
	if err != nil || parsed.User != stagingClusterDB || parsed.DBName != stagingClusterDB ||
		parsed.Net != "unix" || parsed.Addr != socket || !stagingClusterHexPassword(parsed.Passwd) ||
		dsn != stagingClusterDB+":"+parsed.Passwd+"@unix("+socket+")/"+stagingClusterDB || dsn != parsed.FormatDSN() {
		return nil, errors.New("CLI cluster staging requires the scratch Unix socket and staging_cli_cluster account and schema with a hex password and no DSN options")
	}
	cfg := mysql.NewConfig()
	cfg.User, cfg.Passwd, cfg.DBName, cfg.Net, cfg.Addr = stagingClusterDB, parsed.Passwd, stagingClusterDB, "unix", socket
	cfg.Timeout, cfg.ReadTimeout, cfg.WriteTimeout = 2*time.Second, 2*time.Second, 2*time.Second
	slot := filepath.Join(scratch, node)
	return &stagingClusterConfig{
		scratch: scratch, socket: socket, dataDir: filepath.Join(scratch, "data"),
		node: node, identity: filepath.Join(slot, "identity"), version: values["ZEROHOME_APP_VERSION"], mysql: cfg,
	}, nil
}

func stagingClusterHexPassword(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F') {
			return false
		}
	}
	return true
}

// Use raw descriptor operations here: opening an os.File before auditing
// inherited FDs could initialize Go's network poller.
func auditStagingClusterFDs() error {
	dir, err := unix.Open("/proc/self/fd", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return errors.New("CLI cluster staging could not audit inherited descriptors")
	}
	defer unix.Close(dir)
	if dir < 3 {
		return errors.New("CLI cluster staging requires all three supervisor stdio descriptors")
	}
	var buf [4096]byte
	for {
		n, err := unix.ReadDirent(dir, buf[:])
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return errors.New("CLI cluster staging could not audit inherited descriptors")
		}
		if n == 0 {
			break
		}
		_, _, names := unix.ParseDirent(buf[:n], -1, nil)
		for _, name := range names {
			fd, err := strconv.Atoi(name)
			if err != nil {
				return errors.New("CLI cluster staging could not audit inherited descriptors")
			}
			if fd < 3 || fd == dir {
				continue
			}
			flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0)
			if err != nil || flags&unix.FD_CLOEXEC == 0 {
				return errors.New("CLI cluster staging disallows inherited descriptors at fd 3 and above")
			}
		}
	}

	var in, out, diag unix.Stat_t
	inFlags, err := unix.FcntlInt(0, unix.F_GETFL, 0)
	if err != nil || inFlags&(unix.O_ACCMODE|unix.O_PATH) != unix.O_RDONLY || unix.Fstat(0, &in) != nil ||
		in.Mode&unix.S_IFMT != unix.S_IFCHR || uint64(in.Rdev) != unix.Mkdev(1, 3) {
		return errors.New("CLI cluster staging requires read-only /dev/null on stdin")
	}
	outFlags, err := unix.FcntlInt(1, unix.F_GETFL, 0)
	link, linkErr := unix.Readlink("/proc/self/fd/1", buf[:])
	if err != nil || outFlags&(unix.O_ACCMODE|unix.O_PATH) != unix.O_WRONLY || unix.Fstat(1, &out) != nil ||
		out.Mode&unix.S_IFMT != unix.S_IFIFO || linkErr != nil || !strings.HasPrefix(string(buf[:link]), "pipe:[") ||
		unix.Fstat(2, &diag) != nil || (out.Dev == diag.Dev && out.Ino == diag.Ino) || unix.SetNonblock(1, true) != nil {
		return errors.New("CLI cluster staging requires a separate anonymous write-only readiness pipe on stdout")
	}
	return nil
}

// Return a pinned slot directory so the exclusive claim does not follow a
// symlink. The supervisor must own the environment and prevent concurrent
// changes to the scratch tree; these checks do not prove that isolation.
func openStagingClusterSlot(cfg *stagingClusterConfig, uid uint32) (int, error) {
	root, err := unix.Openat2(unix.AT_FDCWD, cfg.scratch, &unix.OpenHow{
		Flags: unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: unix.RESOLVE_NO_SYMLINKS,
	})
	if err != nil {
		return -1, errors.New("CLI cluster staging requires a canonical scratch directory without symlinks (openat2)")
	}
	defer unix.Close(root)
	var st unix.Stat_t
	if unix.Fstat(root, &st) != nil || !stagingClusterPrivateDir(st, uid) ||
		unix.Fstatat(root, "data", &st, unix.AT_SYMLINK_NOFOLLOW) != nil || !stagingClusterPrivateDir(st, uid) ||
		unix.Fstatat(root, "mysql.sock", &st, unix.AT_SYMLINK_NOFOLLOW) != nil || st.Mode&unix.S_IFMT != unix.S_IFSOCK || st.Uid != uid {
		return -1, errors.New("CLI cluster staging requires private owned scratch and MySQL data directories and a local owned socket")
	}
	slot, err := unix.Openat(root, cfg.node, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return -1, errors.New("CLI cluster staging requires a private owned slot directory without symlinks")
	}
	if unix.Fstat(slot, &st) != nil || !stagingClusterPrivateDir(st, uid) {
		unix.Close(slot)
		return -1, errors.New("CLI cluster staging requires a private owned slot directory without symlinks")
	}
	return slot, nil
}

func stagingClusterPrivateDir(st unix.Stat_t, uid uint32) bool {
	return st.Mode == unix.S_IFDIR|0o700 && st.Uid == uid
}

func checkStagingClusterUnusedSlot(slot int) error {
	var st unix.Stat_t
	if err := unix.Fstatat(slot, "started", &st, unix.AT_SYMLINK_NOFOLLOW); err != unix.ENOENT {
		return errors.New("CLI cluster staging slot already claimed or marker cannot be checked")
	}
	if err := unix.Fstatat(slot, "identity", &st, unix.AT_SYMLINK_NOFOLLOW); err != unix.ENOENT {
		return errors.New("CLI cluster staging identity already exists or cannot be checked")
	}
	return nil
}

func claimStagingClusterSlot(slot int) error {
	if err := checkStagingClusterUnusedSlot(slot); err != nil {
		return err
	}
	fd, err := unix.Openat(slot, "started", unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err == unix.EEXIST {
		return errors.New("CLI cluster staging slot already claimed")
	}
	if err != nil {
		return errors.New("CLI cluster staging could not claim slot")
	}
	// Ensure 0600 even with a restrictive inherited umask. Never unlink the
	// marker, including on an error after O_EXCL.
	if errors.Join(unix.Fchmod(fd, 0o600), unix.Close(fd)) != nil {
		return errors.New("CLI cluster staging could not finalize slot claim")
	}
	var st unix.Stat_t
	if err := unix.Fstatat(slot, "identity", &st, unix.AT_SYMLINK_NOFOLLOW); err != unix.ENOENT {
		return errors.New("CLI cluster staging identity already exists or cannot be checked")
	}
	return nil
}
