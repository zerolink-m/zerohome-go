package recording

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

type directory struct{ *os.File }

func openDirectory(path string) (directory, error) {
	if path == "" {
		return directory{}, ErrDirectory
	}
	anchor := "."
	if strings.HasPrefix(path, "/") {
		anchor = "/"
	}
	const flags = unix.O_PATH | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC
	fd, err := unix.Open(anchor, flags, 0)
	if err != nil {
		return directory{}, ErrDirectory
	}
	// Never clean away components before checking them. Open each relative to
	// the descriptor of its verified parent, refusing symlinks even if replaced
	// concurrently or if their destinations lie inside the selected directory.
	for component := range strings.SplitSeq(path, "/") {
		switch component {
		case "", ".":
			continue
		case "..":
			_ = unix.Close(fd)
			return directory{}, ErrDirectory
		}
		next, err := unix.Openat(fd, component, flags, 0)
		_ = unix.Close(fd)
		if err != nil {
			return directory{}, ErrDirectory
		}
		fd = next
	}
	return directory{os.NewFile(uintptr(fd), "recording directory")}, nil
}

func (d directory) close() { _ = d.Close() }

func (d directory) stat(name string) (Metadata, error) {
	var info unix.Stat_t
	err := unix.Fstatat(int(d.Fd()), name, &info, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ENAMETOOLONG) || (err == nil && info.Mode&unix.S_IFMT != unix.S_IFREG) {
		return Metadata{}, ErrNotFound
	}
	if err != nil {
		return Metadata{}, ErrDirectory
	}
	return metadata(name, time.Unix(int64(info.Mtim.Sec), int64(info.Mtim.Nsec)), info.Size), nil
}

func (d directory) walk(ctx context.Context, yield func(Metadata) error) error {
	return d.walkNames(ctx, func(name string) error {
		if !ValidID(name) {
			return nil
		}
		row, err := d.stat(name)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		return yield(row)
	})
}

func (d directory) walkNames(ctx context.Context, yield func(string) error) error {
	fd, err := unix.Openat(int(d.Fd()), ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return ErrDirectory
	}
	entries := os.NewFile(uintptr(fd), "recording directory entries")
	defer entries.Close()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		names, err := entries.Readdirnames(128)
		if err != nil && err != io.EOF {
			return ErrDirectory
		}
		for _, name := range names {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := yield(name); err != nil {
				return err
			}
		}
		if err == io.EOF {
			return nil
		}
	}
}
