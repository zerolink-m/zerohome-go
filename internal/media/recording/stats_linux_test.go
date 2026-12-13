package recording

import (
	"context"
	"os"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func TestAggregate(t *testing.T) {
	root, outside := t.TempDir(), t.TempDir()
	for _, dir := range []string{"1/sub", "2", "3"} {
		if err := os.MkdirAll(root+"/"+dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	for _, path := range []string{root + "/1/a.mp4", root + "/1/sub/b.mkv", root + "/2/c.avi", root + "/2/d.MP4", root + "/1/e.txt", root + "/3/not-selected.mp4", outside + "/other.mp4"} {
		if err := os.WriteFile(path, []byte("abc"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for path, target := range map[string]string{root + "/1/sub/link.mp4": outside + "/other.mp4", root + "/1/link": outside, root + "/4": outside, root + "/1/loop": root + "/1"} {
		if err := os.Symlink(target, path); err != nil {
			t.Fatal(err)
		}
	}
	if err := unix.Mkfifo(root+"/1/pipe.avi", 0600); err != nil {
		t.Fatal(err)
	}
	ids := []int64{1, 2, 4, 5}
	got, err := Aggregate(t.Context(), root, ids)
	if err != nil || got != (Totals{Count: 3, Bytes: 9}) {
		t.Fatalf("got %+v, %v", got, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Aggregate(ctx, root, ids); err != context.Canceled {
		t.Fatal(err)
	}
	if _, err := Aggregate(t.Context(), root+"/4", ids); err != ErrDirectory {
		t.Fatal(err)
	}
	d, err := openDirectory(root)
	if err != nil {
		t.Fatal(err)
	}
	defer d.close()
	scan := statsScan{remaining: 1}
	if err := scan.child(t.Context(), d, "1", 0); err != ErrDirectory {
		t.Fatalf("entry limit: %v", err)
	}
	if err := os.MkdirAll(root+"/2"+strings.Repeat("/sub", 17), 0700); err != nil {
		t.Fatal(err)
	}
	if got, err := Aggregate(t.Context(), root, ids); err != ErrDirectory || got != (Totals{}) {
		t.Fatalf("depth limit: %+v, %v", got, err)
	}
}
