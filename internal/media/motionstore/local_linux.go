package motionstore

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// Local is a directory-backed motion photo store. It is safe for concurrent
// operations. The caller must Close it after use.
type Local struct {
	root           *os.Root
	maxObjectBytes int64
}

// Open pins an existing, trusted storage directory. The caller must control
// the directory tree (including its mounts) and keep it private from other
// writers. The same positive byte limit applies to reads and writes.
func Open(dir string, maxObjectBytes int64) (*Local, error) {
	if maxObjectBytes <= 0 || maxObjectBytes == math.MaxInt64 {
		return nil, ErrInvalidLimit
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	return &Local{root: root, maxObjectBytes: maxObjectBytes}, nil
}

func (s *Local) Close() error { return s.root.Close() }

func splitKey(key string) (dir, filename string, err error) {
	prefix, rest, ok := strings.Cut(key, "/")
	if !ok || prefix != "motion" {
		return "", "", ErrInvalidKey
	}
	camera, filename, ok := strings.Cut(rest, "/")
	if !ok || len(camera) > 19 || !validFilename(filename) {
		return "", "", ErrInvalidKey
	}
	id, parseErr := strconv.ParseInt(camera, 10, 64)
	if parseErr != nil || id <= 0 || camera != strconv.FormatInt(id, 10) {
		return "", "", ErrInvalidKey
	}
	return "motion/" + camera, filename, nil
}

// Put writes an object without storing content-type metadata. It creates
// missing parents and atomically replaces the destination only after syncing
// and closing a private temporary file in the same directory.
func (s *Local) Put(key string, data []byte) error {
	dir, filename, err := splitKey(key)
	if err != nil {
		return err
	}
	if int64(len(data)) > s.maxObjectBytes {
		return ErrTooLarge
	}
	if err := s.root.MkdirAll(dir, 0700); err != nil {
		return err
	}
	parent, err := s.root.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer parent.Close()

	tmp := ".part-" + rand.Text()
	f, err := parent.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	err = writeAndClose(f, data)
	if err == nil {
		err = parent.Rename(tmp, filename)
	}
	if err != nil {
		if cleanupErr := parent.Remove(tmp); cleanupErr != nil && !errors.Is(cleanupErr, fs.ErrNotExist) {
			return errors.Join(err, cleanupErr)
		}
	}
	return err
}

func writeAndClose(f *os.File, data []byte) error {
	_, err := f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	return closeErr
}

// Get reads a regular file. It returns nil, nil for a missing object or a
// non-regular file, and a non-nil empty slice for a stored empty object.
func (s *Local) Get(key string) ([]byte, error) {
	exists, err := s.Exists(key)
	if err != nil || !exists {
		return nil, err
	}
	// If the entry changed since Exists, don't wait on a FIFO. Recheck type
	// and size on the opened file before reading any bytes.
	f, err := s.root.OpenFile(key, os.O_RDONLY|unix.O_NONBLOCK, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	photo, err := s.readRegular(f)
	return photo.Data, err
}

// GetScoped reads an object only from the event's camera directory. Unlike
// internal object lifecycle operations, it rejects symlinks even inside the root.
func (s *Local) GetScoped(cameraID int64, key string) ([]byte, error) {
	_, filename, err := splitKey(key)
	if err != nil {
		return nil, err
	}
	expected, err := Key(cameraID, filename)
	if err != nil || key != expected {
		return nil, ErrInvalidKey
	}
	photo, err := s.readPhoto([]string{"motion", strconv.FormatInt(cameraID, 10)}, filename)
	return photo.Data, err
}

// GetLegacy reads only the original <cameraID>/<basename> layout, without
// falling back from an object key or following camera/leaf symlinks.
func (s *Local) GetLegacy(cameraID int64, filename string) (LegacyPhoto, error) {
	if cameraID <= 0 || !validFilename(filename) {
		return LegacyPhoto{}, ErrInvalidKey
	}
	return s.readPhoto([]string{strconv.FormatInt(cameraID, 10)}, filename)
}

func (s *Local) readPhoto(parents []string, filename string) (LegacyPhoto, error) {
	const flags = unix.O_PATH | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC
	// Get a descriptor to the already pinned directory, then open each
	// component with the kernel's no-follow semantics. os.Root's own resolver
	// follows in-root symlinks even when O_NOFOLLOW is passed to OpenFile.
	root, err := s.root.Open(".")
	if err != nil {
		return LegacyPhoto{}, err
	}
	defer root.Close()
	dirFD := int(root.Fd())
	for _, parent := range parents {
		dirFD, err = unix.Openat(dirFD, parent, flags, 0)
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, unix.ENOTDIR) {
			return LegacyPhoto{}, nil
		}
		if err != nil {
			return LegacyPhoto{}, err
		}
		defer unix.Close(dirFD)
	}
	fd, err := unix.Openat(dirFD, filename, unix.O_PATH|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return LegacyPhoto{}, nil
	}
	if err != nil {
		return LegacyPhoto{}, err
	}
	defer unix.Close(fd)
	// Verify the type before opening for reading; never read-open a device
	// or pipe. The proc descriptor points to the inode checked by Fstat.
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return LegacyPhoto{}, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return LegacyPhoto{}, nil
	}
	readFD, err := unix.Open(fmt.Sprintf("/proc/self/fd/%d", fd), unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		return LegacyPhoto{}, err
	}
	f := os.NewFile(uintptr(readFD), "motion photo")
	defer f.Close()
	return s.readRegular(f)
}

func (s *Local) readRegular(f *os.File) (LegacyPhoto, error) {
	info, err := f.Stat()
	if err != nil {
		return LegacyPhoto{}, err
	}
	if !info.Mode().IsRegular() {
		return LegacyPhoto{}, nil
	}
	if info.Size() > s.maxObjectBytes {
		return LegacyPhoto{}, ErrTooLarge
	}
	// Recheck through a limited reader in case the file grows after Stat.
	data, err := io.ReadAll(io.LimitReader(f, s.maxObjectBytes+1))
	if int64(len(data)) > s.maxObjectBytes {
		return LegacyPhoto{}, ErrTooLarge
	}
	if err != nil {
		return LegacyPhoto{}, err
	}
	return LegacyPhoto{Data: data, Modified: info.ModTime()}, nil
}

// Exists reports whether the key resolves to a regular file, irrespective of
// its size. Missing objects are not errors.
func (s *Local) Exists(key string) (bool, error) {
	if _, _, err := splitKey(key); err != nil {
		return false, err
	}
	info, err := s.root.Stat(key)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return info.Mode().IsRegular(), nil
}

// Delete unlinks an object, or succeeds if it is already missing. It never
// follows a leaf symlink or removes directories.
func (s *Local) Delete(key string) error {
	dir, filename, err := splitKey(key)
	if err != nil {
		return err
	}
	parent, err := s.root.OpenFile(dir, unix.O_PATH|unix.O_DIRECTORY, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer parent.Close()
	// Root.Remove can also remove an empty directory; unlinkat with no
	// flags has the file-only semantics of Python's Path.unlink.
	if err := unix.Unlinkat(int(parent.Fd()), filename, 0); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return &os.PathError{Op: "unlinkat", Path: key, Err: err}
	}
	return nil
}
