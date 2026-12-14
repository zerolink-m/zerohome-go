package main

import (
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// Lock the private directory, not the identity file: registration replaces
// the pending inode. The operator must keep the directory path stable.
func lockClusterDirectory(path string) (func(), error) {
	fd, err := unix.Openat2(unix.AT_FDCWD, filepath.Dir(path), &unix.OpenHow{Flags: unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: unix.RESOLVE_NO_SYMLINKS})
	if err != nil {
		return nil, errClusterSync
	}
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil || int(st.Uid) != os.Geteuid() || st.Mode&0077 != 0 || unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB) != nil {
		_ = unix.Close(fd)
		return nil, errClusterSync
	}
	return func() { _ = unix.Close(fd) }, nil
}
