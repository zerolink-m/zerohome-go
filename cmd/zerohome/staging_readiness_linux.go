//go:build linux && (staging_media || staging_cluster)

package main

import (
	"strings"

	"golang.org/x/sys/unix"
)

const stagingReadinessFD = 1

// Audit stdout before startup I/O, using raw descriptor operations so the
// audit does not initialize Go's network poller. Make the readiness write
// nonblocking so an absent or stalled supervisor cannot hang startup.
func prepareStagingReadinessPipe() bool {
	var out, diag unix.Stat_t
	flags, err := unix.FcntlInt(stagingReadinessFD, unix.F_GETFL, 0)
	if err != nil || flags&(unix.O_ACCMODE|unix.O_PATH) != unix.O_WRONLY ||
		unix.Fstat(stagingReadinessFD, &out) != nil || out.Mode&unix.S_IFMT != unix.S_IFIFO ||
		unix.Fstat(2, &diag) != nil || (out.Dev == diag.Dev && out.Ino == diag.Ino) {
		return false
	}
	var buf [64]byte
	n, err := unix.Readlink("/proc/self/fd/1", buf[:])
	if err != nil || n == len(buf) {
		return false
	}
	link := string(buf[:n])
	return strings.HasPrefix(link, "pipe:[") && strings.HasSuffix(link, "]") && unix.SetNonblock(stagingReadinessFD, true) == nil
}
