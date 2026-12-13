package recording

import (
	"context"
	"math"
	"os"
	"strings"

	"golang.org/x/sys/unix"
)

// name is one decimal camera ID or one entry from Readdirnames, never a path.
func (s *statsScan) child(ctx context.Context, parent directory, name string, depth int) error {
	if depth > 16 {
		return ErrDirectory
	}
	fd, err := unix.Openat(int(parent.Fd()), name, unix.O_PATH|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err == unix.ENOENT || err == unix.ENOTDIR || err == unix.ELOOP {
		// Missing camera directory, link, or concurrently removed/replaced directory.
		return nil
	}
	if err != nil {
		return ErrDirectory
	}
	d := directory{os.NewFile(uintptr(fd), "recording stats directory")}
	defer d.close()
	return d.walkNames(ctx, func(entry string) error {
		if s.remaining <= 0 {
			return ErrDirectory
		}
		s.remaining--
		var st unix.Stat_t
		err := unix.Fstatat(fd, entry, &st, unix.AT_SYMLINK_NOFOLLOW)
		if err == unix.ENOENT {
			return nil
		}
		if err != nil {
			return ErrDirectory
		}
		switch st.Mode & unix.S_IFMT {
		case unix.S_IFDIR:
			return s.child(ctx, d, entry, depth+1)
		case unix.S_IFREG:
			// The stats collector's suffixes differ from playback's MP4 IDs.
			if strings.HasSuffix(entry, ".mp4") || strings.HasSuffix(entry, ".mkv") || strings.HasSuffix(entry, ".avi") {
				if st.Size < 0 || st.Size > math.MaxInt64-s.totals.Bytes {
					return ErrDirectory
				}
				s.totals.Count++
				s.totals.Bytes += st.Size
			}
		}
		return nil
	})
}
