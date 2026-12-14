package recording

import (
	"context"
	"os"
	"strconv"
	"time"

	"golang.org/x/sys/unix"
)

// Like the recorder, do not cross mount points below the trusted root.
const retentionResolve = unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV

func (d directory) scanCamera(ctx context.Context, cameraID int64, visit func(directory, string) error) error {
	fd, err := unix.Openat2(int(d.Fd()), strconv.FormatInt(cameraID, 10), &unix.OpenHow{
		Flags: unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: retentionResolve,
	})
	if err == unix.ENOENT {
		return nil
	}
	if err != nil {
		return ErrDirectory
	}
	camera := directory{os.NewFile(uintptr(fd), "recording camera directory")}
	defer camera.close()
	return camera.walkNames(ctx, func(name string) error { return visit(camera, name) })
}

func (d directory) retentionFile(name string) (retentionCandidate, error) {
	fd, err := unix.Openat2(int(d.Fd()), name, &unix.OpenHow{
		Flags: unix.O_PATH | unix.O_CLOEXEC, Resolve: retentionResolve,
	})
	if err == unix.ENOENT || err == unix.ELOOP || err == unix.EXDEV {
		return retentionCandidate{}, ErrNotFound
	}
	if err != nil {
		return retentionCandidate{}, ErrDirectory
	}
	defer unix.Close(fd)
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil {
		return retentionCandidate{}, ErrDirectory
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Nlink != 1 || st.Size <= 0 {
		return retentionCandidate{}, ErrNotFound
	}
	modified := time.Unix(int64(st.Mtim.Sec), int64(st.Mtim.Nsec))
	return retentionCandidate{metadata(name, modified, st.Size), modified}, nil
}
