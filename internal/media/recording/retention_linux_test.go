package recording

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestRetentionCandidates(t *testing.T) {
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	root := t.TempDir()
	camera := filepath.Join(root, "7")
	cutoff := time.Date(2025, 1, 1, 0, 0, 0, 500, time.UTC)
	old := cutoff.Add(-time.Hour)
	id := func(c string) string { return "20240101T000000Z-" + strings.Repeat(c, 26) + ".mp4" }
	write := func(dir, name string, when time.Time) string {
		must(os.MkdirAll(dir, 0700))
		path := filepath.Join(dir, name)
		must(os.WriteFile(path, []byte("clip"), 0600))
		must(os.Chtimes(path, when, when))
		return path
	}
	write(camera, id("B"), old)
	first := write(camera, id("A"), old)
	generated := "20240101T000000Z-" + rand.Text() + ".mp4"
	write(camera, generated, cutoff.Add(-1))
	write(camera, id("C"), cutoff)
	write(camera, id("D"), cutoff.Add(1))
	write(camera, id("E"), old)
	for _, name := range []string{"." + id("A"), "clip.tmp.mp4", "active.mp4", id("F") + ".part", id("0"),
		"20240231" + id("G")[8:], "20260101" + id("H")[8:]} {
		write(camera, name, old)
	}
	for _, dir := range []string{root, filepath.Join(root, "70"), filepath.Join(root, "07"), filepath.Join(camera, "nested")} {
		write(dir, id("I"), old)
	}
	must(os.Symlink(first, filepath.Join(camera, id("J"))))
	must(os.Link(write(camera, id("K"), old), filepath.Join(root, "alias")))
	must(unix.Mkfifo(filepath.Join(camera, id("L")), 0600))
	must(os.Truncate(write(camera, id("M"), old), 0))
	must(os.Symlink(camera, filepath.Join(root, "8")))
	must(os.Symlink(root, filepath.Join(root, "link")))

	p := RetentionPolicy{AsOf: cutoff.Add(time.Hour), MaxAge: time.Hour, ActiveIDs: []string{id("E")}}
	want := []Metadata{metadata(id("A"), old, 4), metadata(id("B"), old, 4), metadata(generated, cutoff.Add(-1), 4)}
	for range 2 {
		got, err := RetentionCandidates(t.Context(), root, 7, p)
		must(err)
		if !slices.Equal(got, want) {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	}
	data, err := os.ReadFile(first)
	must(err)
	if string(data) != "clip" {
		t.Fatal("recording changed")
	}
	for _, path := range []string{"", "/", "relative", root + "/..", root + "/link"} {
		if _, err := RetentionCandidates(t.Context(), path, 7, p); !errors.Is(err, ErrDirectory) {
			t.Errorf("root %q: %v", path, err)
		}
	}
	if _, err := RetentionCandidates(t.Context(), root, 8, p); !errors.Is(err, ErrDirectory) {
		t.Errorf("camera link: %v", err)
	}
	if got, err := RetentionCandidates(t.Context(), root, 9, p); err != nil || len(got) != 0 {
		t.Errorf("absent camera: %v, %v", got, err)
	}
}

func TestRetentionFailsClosed(t *testing.T) {
	root := t.TempDir()
	asOf := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	p := RetentionPolicy{asOf, time.Hour, []string{}}
	check := func(ctx context.Context, camera int64, policy RetentionPolicy, want error) {
		t.Helper()
		got, err := RetentionCandidates(ctx, root, camera, policy)
		if got != nil || !errors.Is(err, want) {
			t.Fatalf("got %d rows, %v; want nil, %v", len(got), err, want)
		}
	}
	for _, bad := range []RetentionPolicy{
		{time.Time{}, time.Hour, []string{}}, {asOf, 0, []string{}}, {asOf, -1, []string{}},
		{asOf, time.Hour, nil}, {asOf, time.Hour, []string{"../active.mp4"}},
	} {
		check(t.Context(), 1, bad, ErrRetentionPolicy)
	}
	check(t.Context(), 0, p, ErrRetentionPolicy)
	check(t.Context(), -1, p, ErrRetentionPolicy)
	check(t.Context(), 1, RetentionPolicy{asOf, time.Hour, make([]string, maxRetentionIDs+1)}, ErrRetentionLimit)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	check(ctx, 1, p, context.Canceled)

	dir := filepath.Join(root, "1")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	for i := 0; i <= maxRetentionIDs; i++ {
		stamp := asOf.Add(-24 * time.Hour).Add(time.Duration(i) * time.Second)
		path := filepath.Join(dir, fmt.Sprintf("%s-AAAAAAAAAAAAAAAAAAAAAAAAAA.mp4", stamp.Format("20060102T150405Z")))
		if err := os.WriteFile(path, []byte("clip"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, stamp, stamp); err != nil {
			t.Fatal(err)
		}
	}
	check(t.Context(), 1, p, ErrRetentionLimit)
}
