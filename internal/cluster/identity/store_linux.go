package identity

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

func read(path string) (Identity, error) {
	dir, name, err := openParent(path, unix.O_PATH)
	if err != nil {
		return Identity{}, err
	}
	defer unix.Close(dir)
	return readAt(dir, name)
}

func provision(path, requestedID string) (Identity, error) {
	dir, name, err := openParent(path, unix.O_RDONLY)
	if err != nil {
		return Identity{}, err
	}
	defer unix.Close(dir)

	id, err := readAt(dir, name)
	if err == nil {
		// An existing entry may have just been linked by a concurrent provisioner
		// that has not yet synced the directory.
		return syncParent(dir, id)
	}
	if !errors.Is(err, missingEntry) {
		return Identity{}, err
	}

	value := trim(requestedID)
	if !utf8.ValidString(value) || utf8.RuneCountInString(value) > maxID {
		return Identity{}, ErrRequestedID
	}
	if value == "" {
		host, err := os.Hostname()
		if err != nil {
			return Identity{}, fmt.Errorf("get node hostname: %w", err)
		}
		host = trim(strings.ToValidUTF8(host, "�"))
		if host == "" {
			host = "node"
		}
		var suffix [5]byte
		rand.Read(suffix[:])
		value = truncate(host, 52) + "-" + hex.EncodeToString(suffix[:])
	}

	file, err := stage(dir, value, "pending")
	if err != nil {
		return Identity{}, err
	}
	defer file.Close()
	// The procfs descriptor form works without CAP_DAC_READ_SEARCH. linkat
	// fails if anything is already at name; it never replaces the winner.
	if err := unix.Linkat(unix.AT_FDCWD, fdPath(int(file.Fd())), dir, name, unix.AT_SYMLINK_FOLLOW); err != nil {
		if !errors.Is(err, unix.EEXIST) {
			return Identity{}, fmt.Errorf("publish node identity: %w", err)
		}
		id, err := readAt(dir, name)
		if err != nil {
			return Identity{}, err
		}
		return syncParent(dir, id)
	}
	return syncParent(dir, Identity{NodeID: value, Pending: true})
}

func openParent(path string, flags int) (fd int, name string, err error) {
	fd, err = unix.Openat2(unix.AT_FDCWD, filepath.Dir(path), &unix.OpenHow{
		Flags: uint64(flags | unix.O_DIRECTORY | unix.O_CLOEXEC), Resolve: unix.RESOLVE_NO_SYMLINKS,
	})
	if err != nil {
		return -1, "", fmt.Errorf("open node identity directory: %w", err)
	}
	return fd, filepath.Base(path), nil
}

// Only ENOENT from the entry lookup is a license to provision, not an ENOENT
// from e.g. a missing procfs mount while opening a pinned regular file.
var missingEntry = fmt.Errorf("node identity is missing: %w", unix.ENOENT)

func readAt(dir int, name string) (Identity, error) {
	fd, err := unix.Openat(dir, name, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if errors.Is(err, unix.ENOENT) {
		return Identity{}, missingEntry
	}
	if err != nil {
		return Identity{}, fmt.Errorf("locate node identity: %w", err)
	}
	defer unix.Close(fd)

	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return Identity{}, fmt.Errorf("stat node identity: %w", err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Size > maxRecord {
		return Identity{}, ErrRecord
	}
	// Reopen the pinned inode, not the original pathname: checking the type
	// before taking a readable descriptor never opens FIFOs/devices for I/O.
	readFD, err := unix.Open(fdPath(fd), unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		return Identity{}, fmt.Errorf("open pinned node identity: %w", err)
	}
	file := os.NewFile(uintptr(readFD), "node identity")
	defer file.Close()
	var opened unix.Stat_t
	if err := unix.Fstat(readFD, &opened); err != nil {
		return Identity{}, fmt.Errorf("stat opened node identity: %w", err)
	}
	if opened.Mode&unix.S_IFMT != unix.S_IFREG || opened.Dev != st.Dev || opened.Ino != st.Ino || opened.Size > maxRecord {
		return Identity{}, ErrRecord
	}
	body, err := io.ReadAll(io.LimitReader(file, maxRecord+1))
	if err != nil {
		return Identity{}, fmt.Errorf("read node identity: %w", err)
	}
	return parse(body)
}

func syncParent(dir int, id Identity) (Identity, error) {
	if err := unix.Fsync(dir); err != nil {
		return Identity{}, fmt.Errorf("sync node identity directory: %w", err)
	}
	return id, nil
}

func fdPath(fd int) string { return fmt.Sprintf("/proc/self/fd/%d", fd) }

func stage(dir int, value, state string) (out *os.File, err error) {
	// Stage an unnamed inode: nothing to clean up after a crash, and no
	// temporary pathname that another process can replace before publication.
	fd, err := unix.Openat(dir, ".", unix.O_TMPFILE|unix.O_WRONLY|unix.O_CLOEXEC, 0600)
	if err != nil {
		return nil, fmt.Errorf("stage node identity: %w", err)
	}
	file := os.NewFile(uintptr(fd), "staged node identity")
	defer func() {
		if err != nil {
			file.Close()
		}
	}()
	if err := unix.Fchmod(fd, 0600); err != nil {
		return nil, fmt.Errorf("set node identity permissions: %w", err)
	}
	record := struct {
		NodeID string `json:"node_id"`
		State  string `json:"state"`
	}{NodeID: value, State: state}
	if err := json.NewEncoder(file).Encode(record); err != nil {
		return nil, fmt.Errorf("write node identity: %w", err)
	}
	if err := file.Sync(); err != nil {
		return nil, fmt.Errorf("sync node identity: %w", err)
	}

	return file, nil
}

func markRegistered(path string, expected Identity) error {
	dir, name, err := openParent(path, unix.O_RDONLY)
	if err != nil {
		return err
	}
	defer unix.Close(dir)
	current, err := readAt(dir, name)
	if err != nil {
		return err
	}
	if current != expected {
		return ErrRecord
	}
	if !current.Pending {
		return nil
	}
	file, err := stage(dir, current.NodeID, "registered")
	if err != nil {
		return err
	}
	defer file.Close()
	tmp := ".registered-" + rand.Text()
	if err := unix.Linkat(unix.AT_FDCWD, fdPath(int(file.Fd())), dir, tmp, unix.AT_SYMLINK_FOLLOW); err != nil {
		return err
	}
	if err := unix.Renameat(dir, tmp, dir, name); err != nil {
		unix.Unlinkat(dir, tmp, 0)
		return err
	}
	return unix.Fsync(dir)
}
