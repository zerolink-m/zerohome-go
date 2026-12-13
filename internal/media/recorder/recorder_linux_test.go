package recorder

import (
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/procgroup"
)

func scratch(t *testing.T) (root, camera string) {
	t.Helper()
	root = t.TempDir()
	camera = filepath.Join(root, "42")
	if err := os.Mkdir(camera, 0700); err != nil {
		t.Fatal(err)
	}
	return root, camera
}

func framingFixture() []byte {
	var b []byte
	for _, kind := range []string{"ftyp", "moov", "moof", "mdat"} {
		b = binary.BigEndian.AppendUint32(b, 16)
		b = append(b, kind...)
		b = append(b, make([]byte, 8)...)
	}
	return b
}

func TestRejectInvalidSource(t *testing.T) {
	root, dir := scratch(t)
	source := framingFixture()
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"empty", nil}, {"oversized", make([]byte, MaxInputBytes+1)},
		{"init only", source[:32]}, {"truncated mdat", source[:len(source)-1]},
		{"partial next box", append(source, 1, 2)}, {"duplicate generation", append(framingFixture(), source...)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if id, err := Record(t.Context(), root, 42, tc.data); id != "" || !errors.Is(err, ErrInput) {
				t.Fatalf("Record = %q, %v", id, err)
			}
		})
	}
	assertEmpty(t, dir)
}

func TestRejectWrongDestination(t *testing.T) {
	root, camera := scratch(t)
	outside := t.TempDir()
	rootLink := filepath.Join(outside, "root-link")
	if err := os.Symlink(root, rootLink); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "43")); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		root string
		id   int64
	}{
		{"/", 42}, {"relative", 42}, {root + "/42/..", 42},
		{rootLink, 42}, {root, 43}, {root, 44}, {root, 0}, {root, -1},
	} {
		if id, err := Record(t.Context(), tc.root, tc.id, framingFixture()); id != "" || !errors.Is(err, ErrDestination) {
			t.Fatalf("Record(%q, %d) = %q, %v", tc.root, tc.id, id, err)
		}
	}
	assertEmpty(t, camera)
	entries, err := os.ReadDir(outside)
	if err != nil || len(entries) != 1 || entries[0].Name() != "root-link" {
		t.Fatalf("outside entries = %v, %v", entries, err)
	}
}

func TestProcessFailuresLeaveNoFiles(t *testing.T) {
	for _, tc := range []struct {
		name, script string
		want         error
		timeout      time.Duration
	}{
		{"missing executable", "", ErrProcess, 5 * time.Second},
		{"failed process", "printf partial; exit 7", ErrProcess, 5 * time.Second},
		{"success without output", "exit 0", ErrOutput, 5 * time.Second},
		{"success with partial output", "printf '\\000\\000\\000\\020ftyp12345678'; exit 0", ErrOutput, 5 * time.Second},
		{"stuck process", "trap '' TERM; printf partial; while :; do :; done", context.DeadlineExceeded, 250 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, dir := scratch(t)
			program := filepath.Join(t.TempDir(), "ffmpeg")
			if tc.script != "" {
				if err := os.WriteFile(program, []byte("#!/bin/sh\n"+tc.script+"\n"), 0700); err != nil {
					t.Fatal(err)
				}
			}
			started := time.Now()
			id, err := record(t.Context(), root, 42, framingFixture(), program, tc.timeout)
			if errors.Is(err, procgroup.ErrUnsupported) {
				t.Skip(err)
			}
			if id != "" || !errors.Is(err, tc.want) {
				t.Fatalf("Record = %q, %v; want %v", id, err, tc.want)
			}
			if tc.want == context.DeadlineExceeded && time.Since(started) > 3*time.Second {
				t.Fatal("process did not stop promptly")
			}
			assertEmpty(t, dir)
		})
	}
}

func TestPartialOutputInvisibleDuringRun(t *testing.T) {
	root, dir := scratch(t)
	program := filepath.Join(t.TempDir(), "ffmpeg")
	marker := filepath.Join(filepath.Dir(program), "writing")
	// Use the pathname of the invoked script, not a path passed to Record.
	script := "#!/bin/sh\nprintf partial\n: > \"${0%/*}/writing\"\nwhile :; do :; done\n"
	if err := os.WriteFile(program, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	var result error
	go func() {
		defer close(done)
		_, result = record(ctx, root, 42, framingFixture(), program, 5*time.Second)
	}()
	defer func() { cancel(); <-done }()
	until := time.NewTimer(3 * time.Second)
	defer until.Stop()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-done:
			if errors.Is(result, procgroup.ErrUnsupported) {
				t.Skip(result)
			}
			t.Fatalf("process ended before writing: %v", result)
		case <-until.C:
			t.Fatal("process did not begin writing")
		case <-tick.C:
			if _, err := os.Stat(marker); err == nil {
				assertEmpty(t, dir)
				cancel()
				<-done
				if !errors.Is(result, context.Canceled) {
					t.Fatalf("Record: %v", result)
				}
				assertEmpty(t, dir)
				return
			}
		}
	}
}

func assertEmpty(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("destination entries = %v, %v; want empty", entries, err)
	}
}
