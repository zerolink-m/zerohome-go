package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestConfigureMotionOptIn(t *testing.T) {
	t.Setenv(recordingRootEnv, "")
	t.Setenv(motionRootEnv, "")
	h, closeService, err := configure("", "")
	if err != nil || h == nil || closeService == nil {
		t.Fatalf("disabled: %v", err)
	}
	closeService()

	root := t.TempDir()
	t.Setenv(motionRootEnv, root)
	if h, closeService, err := configure("", ""); err == nil || !strings.Contains(err.Error(), "ZEROHOME_MYSQL_DSN") || h != nil || closeService != nil {
		t.Fatalf("missing database: %v", err)
	}
	link := filepath.Join(root, "link")
	if err := os.Symlink(root, link); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(root, "file")
	if err := os.WriteFile(file, nil, 0600); err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{"private-root", "/", root + "/child/..", root + "/missing", link, file} {
		t.Setenv(motionRootEnv, raw)
		h, closeService, err := configure("", "invalid DSN")
		if err == nil || !strings.Contains(err.Error(), motionRootEnv) || strings.Contains(err.Error(), raw) || h != nil || closeService != nil {
			t.Fatalf("expected redacted root error before database setup, got %v", err)
		}
	}
}

func TestMotionRootPinned(t *testing.T) {
	root := filepath.Join(t.TempDir(), "photos")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	local, err := openMotionRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()
	const key = "motion/3/photo.jpg"
	if err := local.Put(key, []byte("fixture")); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(root, root+"-moved"); err != nil {
		t.Fatal(err)
	}
	if data, err := local.GetScoped(3, key); err != nil || string(data) != "fixture" {
		t.Fatalf("pinned read: %q, %v", data, err)
	}
}
