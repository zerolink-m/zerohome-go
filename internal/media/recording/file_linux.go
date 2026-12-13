package recording

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"time"

	"golang.org/x/sys/unix"
)

func openFile(root, relative string) (File, error) {
	dir, err := openDirectory(root)
	if err != nil {
		return File{}, err
	}
	defer dir.close()

	// Resolve everything below the pinned root in one kernel operation. Do
	// not downgrade to ordinary path opens if openat2 is unavailable.
	fd, err := unix.Openat2(int(dir.Fd()), relative, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS,
	})
	if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ENAMETOOLONG) || errors.Is(err, unix.ELOOP) || errors.Is(err, unix.ENOTDIR) {
		return File{}, ErrNotFound
	}
	if err != nil {
		return File{}, ErrDirectory
	}
	defer unix.Close(fd)

	// Never open a device, pipe, or socket for reading. The O_PATH descriptor
	// pins the regular inode across the check and the read open through procfs.
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil {
		return File{}, ErrDirectory
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return File{}, ErrNotFound
	}
	readFD, err := unix.Open(fmt.Sprintf("/proc/self/fd/%d", fd), unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		return File{}, ErrDirectory
	}
	var opened unix.Stat_t
	if unix.Fstat(readFD, &opened) != nil || opened.Mode&unix.S_IFMT != unix.S_IFREG ||
		opened.Dev != st.Dev || opened.Ino != st.Ino {
		_ = unix.Close(readFD)
		return File{}, ErrDirectory
	}
	st = opened
	version := fmt.Sprintf("%d:%d:%d:%d:%d:%d:%d", st.Dev, st.Ino, st.Size, st.Mtim.Sec, st.Mtim.Nsec, st.Ctim.Sec, st.Ctim.Nsec)
	return File{
		File: os.NewFile(uintptr(readFD), "recording file"), Size: st.Size,
		Modified: time.Unix(int64(st.Mtim.Sec), int64(st.Mtim.Nsec)),
		ETag:     fmt.Sprintf(`"%x"`, sha256.Sum256([]byte(version))),
	}, nil
}
