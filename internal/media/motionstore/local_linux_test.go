package motionstore

import (
	"errors"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

const testKey = "motion/42/1734000000_person_699e1dcb.jpg"

func openTestStore(t *testing.T, dir string, limit int64) *Local {
	t.Helper()
	s, err := Open(dir, limit)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func checkMissing(t *testing.T, s *Local, key string) {
	t.Helper()
	if data, err := s.Get(key); data != nil || err != nil {
		t.Fatalf("Get(%q) = %q, %v; want nil, nil", key, data, err)
	}
	if exists, err := s.Exists(key); exists || err != nil {
		t.Fatalf("Exists(%q) = %v, %v; want false, nil", key, exists, err)
	}
}

func checkContent(t *testing.T, s *Local, key, want string) {
	t.Helper()
	if got, err := s.Get(key); got == nil || string(got) != want || err != nil {
		t.Fatalf("Get(%q) = %q, %v; want stored %q", key, got, err, want)
	}
	if exists, err := s.Exists(key); !exists || err != nil {
		t.Fatalf("Exists(%q) = %v, %v; want true, nil", key, exists, err)
	}
}

func TestLocalLifecycle(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir, 10)
	key, err := Key(42, filepath.Base(testKey))
	if err != nil || key != testKey {
		t.Fatalf("Key() = %q, %v; want %q", key, err, testKey)
	}
	checkMissing(t, s, key)
	if err := s.Delete(key); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(key, []byte("old")); err != nil {
		t.Fatal(err)
	}
	checkContent(t, s, key, "old")
	old, err := os.Open(filepath.Join(dir, key))
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	if err := s.Put(key, []byte("new object")); err != nil {
		t.Fatal(err)
	}
	checkContent(t, s, key, "new object")
	if data, err := io.ReadAll(old); string(data) != "old" || err != nil {
		t.Fatalf("old descriptor after replacement = %q, %v", data, err)
	}
	if err := s.Put(key, nil); err != nil {
		t.Fatal(err)
	}
	checkContent(t, s, key, "")
	for range 2 {
		if err := s.Delete(key); err != nil {
			t.Fatal(err)
		}
		checkMissing(t, s, key)
	}
}

func TestLocalLimits(t *testing.T) {
	dir := t.TempDir()
	for _, limit := range []int64{-1, 0, math.MaxInt64} {
		if _, err := Open(dir, limit); !errors.Is(err, ErrInvalidLimit) {
			t.Errorf("Open with limit %d: %v", limit, err)
		}
	}
	s := openTestStore(t, dir, 4)
	if err := s.Put(testKey, []byte("large")); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("oversized Put: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "motion")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("oversized Put created directories: %v", err)
	}
	if err := s.Put(testKey, []byte("good")); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(testKey, []byte("large")); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("oversized Put: %v", err)
	}
	checkContent(t, s, testKey, "good")
	if err := os.WriteFile(filepath.Join(dir, testKey), []byte("large"), 0600); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Get(testKey); got != nil || !errors.Is(err, ErrTooLarge) {
		t.Fatalf("oversized Get = %q, %v", got, err)
	}
	if exists, err := s.Exists(testKey); !exists || err != nil {
		t.Fatalf("oversized object Exists = %v, %v", exists, err)
	}
	if err := s.Delete(testKey); err != nil {
		t.Fatal(err)
	}
}

func TestLocalRejectsUnscopedKeys(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir, 10)
	for _, key := range []string{
		"", "/motion/42/x.jpg", "x/42/x.jpg", "motion/42", "motion/42/", "motion/42//x.jpg",
		"motion/./x.jpg", "motion/../x.jpg", "motion/42/..", "motion/42/../x.jpg", "motion/42/sub/x.jpg",
		"motion/42/x\\y.jpg", "motion/42/x\x00.jpg", "motion/42/x\n.jpg", "motion/42/x:y.jpg", "motion/42/.part-x",
		"motion/0/x.jpg", "motion/-1/x.jpg", "motion/01/x.jpg", "motion/+1/x.jpg", "motion/9223372036854775808/x.jpg",
		"motion/42/" + strings.Repeat("a", 256),
	} {
		if err := s.Put(key, nil); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("Put(%q): %v", key, err)
		}
		if _, err := s.Get(key); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("Get(%q): %v", key, err)
		}
		if _, err := s.Exists(key); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("Exists(%q): %v", key, err)
		}
		if err := s.Delete(key); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("Delete(%q): %v", key, err)
		}
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatalf("invalid keys had side effects: %v, %v", entries, err)
	}
	if _, err := Key(0, "x.jpg"); !errors.Is(err, ErrInvalidKey) {
		t.Errorf("Key with invalid camera: %v", err)
	}
	if _, err := Key(42, "../x.jpg"); !errors.Is(err, ErrInvalidKey) {
		t.Errorf("Key with invalid filename: %v", err)
	}
}

func TestLocalLeafTypesAndFailedReplace(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir, 10)
	entry := filepath.Join(dir, testKey)
	if err := os.MkdirAll(entry, 0700); err != nil {
		t.Fatal(err)
	}
	checkMissing(t, s, testKey)
	if err := s.Delete(testKey); err == nil {
		t.Fatal("Delete removed a directory")
	}
	if err := s.Put(testKey, []byte("x")); err == nil {
		t.Fatal("Put replaced a directory")
	}
	entries, err := os.ReadDir(filepath.Dir(entry))
	if err != nil || len(entries) != 1 || !entries[0].IsDir() || entries[0].Name() != filepath.Base(entry) {
		t.Fatalf("after failed replacement: %v, %v", entries, err)
	}
	if err := os.Remove(entry); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mkfifo(entry, 0600); err != nil {
		t.Fatal(err)
	}
	checkMissing(t, s, testKey)
	if err := s.Delete(testKey); err != nil {
		t.Fatal(err)
	}
	checkMissing(t, s, testKey)
}

func TestLocalSymlinksCannotEscapeRoot(t *testing.T) {
	container := t.TempDir()
	dir := filepath.Join(container, "root")
	outside := filepath.Join(container, "outside")
	filename := filepath.Base(testKey)
	for _, path := range []string{filepath.Join(dir, "motion"), outside} {
		if err := os.MkdirAll(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	external := filepath.Join(outside, filename)
	if err := os.WriteFile(external, []byte("outside"), 0600); err != nil {
		t.Fatal(err)
	}
	s := openTestStore(t, dir, 10)
	camera := filepath.Join(dir, "motion", "42")
	// Use a relative target that would traverse out of the trusted root.
	if err := os.Symlink("../../outside", camera); err != nil {
		t.Fatal(err)
	}
	if data, err := s.Get(testKey); data != nil || err == nil {
		t.Fatalf("Get through escaping parent = %q, %v", data, err)
	}
	if exists, err := s.Exists(testKey); exists || err == nil {
		t.Fatalf("Exists through escaping parent = %v, %v", exists, err)
	}
	if err := s.Put(testKey, []byte("inside")); err == nil {
		t.Fatal("Put accepted escaping parent")
	}
	if err := s.Delete(testKey); err == nil {
		t.Fatal("Delete accepted escaping parent")
	}
	if err := os.Remove(camera); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(camera, 0700); err != nil {
		t.Fatal(err)
	}
	entry := filepath.Join(camera, filename)
	if err := os.Symlink(external, entry); err != nil {
		t.Fatal(err)
	}
	if data, err := s.Get(testKey); data != nil || err == nil {
		t.Fatalf("Get through escaping leaf = %q, %v", data, err)
	}
	if exists, err := s.Exists(testKey); exists || err == nil {
		t.Fatalf("Exists through escaping leaf = %v, %v", exists, err)
	}
	if err := s.Put(testKey, []byte("inside")); err != nil {
		t.Fatal(err)
	}
	checkContent(t, s, testKey, "inside")
	if err := os.Remove(entry); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(external, entry); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(testKey); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(entry); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("leaf symlink still present: %v", err)
	}
	if got, err := os.ReadFile(external); string(got) != "outside" || err != nil {
		t.Fatalf("outside object changed: %q, %v", got, err)
	}
}

func TestLocalPinsRootDescriptor(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "root")
	if _, err := Open(dir, 10); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Open missing root: %v", err)
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	s := openTestStore(t, dir, 10)
	moved := filepath.Join(base, "moved")
	if err := os.Rename(dir, moved); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(testKey, []byte("pinned")); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(moved, testKey)); err != nil || string(got) != "pinned" {
		t.Fatalf("read in original root = %q, %v", got, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "motion")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("replacement root was written: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(testKey, nil); !errors.Is(err, fs.ErrClosed) {
		t.Fatalf("Put after Close: %v", err)
	}
}
