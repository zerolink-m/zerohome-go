package recording

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestOpenFileConfinedToRoot(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	root, outside := filepath.Join(base, "root"), filepath.Join(base, "other")
	cam := filepath.Join(root, "camera")
	for _, dir := range []string{cam, outside, filepath.Join(cam, "directory.mp4")} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	const name = "recording.MP4"
	for dir, data := range map[string]string{cam: "original recording", outside: "other bytes"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for link, target := range map[string]string{
		filepath.Join(cam, "link.mp4"):     filepath.Join(outside, name),
		filepath.Join(cam, "internal.mp4"): filepath.Join(cam, name),
		filepath.Join(root, "dirlink"):     cam,
		filepath.Join(base, "rootlink"):    root,
	} {
		if err := os.Symlink(target, link); err != nil {
			t.Fatal(err)
		}
	}
	if err := unix.Mkfifo(filepath.Join(cam, "pipe.mp4"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		root, path, id string
		want           error
	}{
		{root, cam, "../recording.MP4", ErrNotFound},
		{root, cam, "pipe.mp4", ErrNotFound},
		{root, cam, "directory.mp4", ErrNotFound},
		{root, cam, "link.mp4", ErrNotFound},
		{root, cam, "internal.mp4", ErrNotFound},
		{root, filepath.Join(root, "dirlink"), name, ErrNotFound},
		{root, outside, name, ErrDirectory},
		{root, cam + "/../camera", name, ErrDirectory},
		{filepath.Join(base, "rootlink"), filepath.Join(base, "rootlink", "camera"), name, ErrDirectory},
	} {
		file, err := OpenFile(ctx, tc.root, tc.path, tc.id)
		if file.File != nil {
			file.Close()
		}
		if !errors.Is(err, tc.want) {
			t.Errorf("OpenFile(%q, %q, %q) = %v, want %v", tc.root, tc.path, tc.id, err, tc.want)
		}
	}

	file, err := OpenFile(ctx, root, cam, name)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	// Replacing the pathname must not switch an in-flight response to the new inode.
	if err := os.Rename(filepath.Join(cam, name), filepath.Join(cam, "old.mp4")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cam, name), []byte("other bytes"), 0600); err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(file)
	if err != nil || string(data) != "original recording" || file.Size != int64(len(data)) || file.ETag == "" || file.Modified.IsZero() {
		t.Fatalf("pinned file = %q, %v; metadata = %#v", data, err, file)
	}
	replacement, err := OpenFile(ctx, root, cam, name)
	if err != nil {
		t.Fatal(err)
	}
	defer replacement.Close()
	if replacement.ETag == file.ETag {
		t.Fatal("replacement reused ETag")
	}
}
