package main

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCameraIDMustBeCanonicalDecimal(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "8"), 0700); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"010", "0x8", "+8", "8", "8 -camera 9"} {
		var buf bytes.Buffer
		err := run(t.Context(), []string{"-root", root, "-camera", id, "-max-age", "24h", "-no-active"}, &buf, io.Discard, time.Now())
		if id == "8" {
			if err != nil || buf.Len() == 0 {
				t.Fatalf("valid camera rejected: %v", err)
			}
		} else if err == nil || buf.Len() != 0 {
			t.Errorf("unexpected camera selection for %q: %s", id, buf.String())
		}
	}
}

func TestPreview(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "7")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	name := "20240101T000000Z-AAAAAAAAAAAAAAAAAAAAAAAAAA.mp4"
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte("clip"), 0600); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	old := now.Add(-48 * time.Hour)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}
	base := []string{"-root", root, "-camera", "7", "-max-age", "24h"}
	for _, tc := range []struct {
		args []string
		want int
	}{
		{nil, -1}, {[]string{"-camera", "7", "-no-active"}, -1}, {[]string{"-active", name, "-no-active"}, -1}, {[]string{"-no-active", "-delete"}, -1},
		{[]string{"-active", name}, 0}, {[]string{"-no-active"}, 1},
	} {
		var buf bytes.Buffer
		err := run(t.Context(), append(base, tc.args...), &buf, io.Discard, now)
		if tc.want < 0 {
			if err == nil || buf.Len() != 0 {
				t.Fatalf("accepted %v", tc.args)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		var p preview
		if err := json.Unmarshal(buf.Bytes(), &p); err != nil || p.CameraID != 7 || len(p.Candidates) != tc.want || p.CandidateBytes != int64(4*tc.want) || !p.Before.Equal(now.Add(-24*time.Hour)) {
			t.Fatalf("%v: %s", tc.args, buf.String())
		}
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "clip" {
		t.Fatal("preview changed recording")
	}
}
