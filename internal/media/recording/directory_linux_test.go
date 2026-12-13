package recording

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestMetadataUsesOnlySelectedDirectory(t *testing.T) {
	ctx := context.Background()
	parent := t.TempDir()
	root := filepath.Join(parent, "recordings")
	cam := filepath.Join(root, "camera")
	other := filepath.Join(parent, "recordings-other")
	for _, dir := range []string{cam, other, filepath.Join(cam, "nested.mp4")} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	for _, file := range []string{filepath.Join(cam, "one.MP4"), filepath.Join(cam, ".mp4"), filepath.Join(cam, "other.mkv"), filepath.Join(other, "outside.mp4")} {
		if err := os.WriteFile(file, []byte("not actual video"), 0000); err != nil {
			t.Fatal(err)
		}
	}
	mtime := time.Unix(1_700_000_000, 900_000_000)
	file := filepath.Join(cam, "one.MP4")
	if err := os.Chtimes(file, mtime, mtime); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mkfifo(filepath.Join(cam, "pipe.mp4"), 0600); err != nil {
		t.Fatal(err)
	}
	for link, target := range map[string]string{
		filepath.Join(cam, "linked.mp4"):     file,
		filepath.Join(cam, "escape.mp4"):     filepath.Join(other, "outside.mp4"),
		filepath.Join(root, "alias"):         cam,
		filepath.Join(parent, "linked-root"): root,
	} {
		if err := os.Symlink(target, link); err != nil {
			t.Fatal(err)
		}
	}
	want := Metadata{ID: "one.MP4", Filename: "one.MP4", Format: "mp4", StartedAt: mtime.Unix(), SizeBytes: 16}
	if got, err := Read(ctx, root, cam, "one.MP4"); got != want || err != nil {
		t.Fatalf("Read = %#v, %v; want %#v", got, err, want)
	}
	var rows []Metadata
	if err := Walk(ctx, root, cam, func(row Metadata) error { rows = append(rows, row); return nil }); err != nil || !reflect.DeepEqual(rows, []Metadata{want}) {
		t.Fatalf("Walk = %#v, %v", rows, err)
	}
	for _, id := range []string{"", ".", "..", "../recordings-other/outside.mp4", "nested.mp4/one.MP4", `dir\one.MP4`, "bad\x00.mp4", ".mp4", "missing.mp4", "linked.mp4", "escape.mp4", "nested.mp4", "pipe.mp4"} {
		if _, err := Read(ctx, root, cam, id); !errors.Is(err, ErrNotFound) {
			t.Errorf("Read(%q) error = %v; want ErrNotFound", id, err)
		}
	}
	for _, pair := range [][2]string{{root, other}, {root, filepath.Join(root, "alias")}, {root, filepath.Join(root, "alias", "nested.mp4")}, {root, ""}, {root, cam + "/../camera"}, {"/", cam}, {"", cam}, {filepath.Join(parent, "linked-root"), filepath.Join(parent, "linked-root", "camera")}} {
		if _, err := Read(ctx, pair[0], pair[1], "one.MP4"); !errors.Is(err, ErrDirectory) {
			t.Errorf("Read(%q, %q) error = %v; want ErrDirectory", pair[0], pair[1], err)
		}
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := Walk(cancelled, root, cam, func(Metadata) error { t.Fatal("unexpected entry"); return nil }); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
