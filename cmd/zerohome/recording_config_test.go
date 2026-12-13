package main

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/zerolink-m/zerohome-go/internal/httpapi"
)

func TestLoadRecordingConfig(t *testing.T) {
	base := t.TempDir()
	sep := string(filepath.Separator)
	fsRoot := filepath.VolumeName(base) + sep
	nonexistent := filepath.Join(base, "not-created")
	for _, tc := range []struct {
		name, raw, root string
		invalid         bool
	}{
		{name: "disabled by default"},
		{name: "absolute directory", raw: base, root: base},
		{name: "no filesystem lookup", raw: nonexistent, root: nonexistent},
		{name: "normalize operator spelling", raw: base + sep + "." + sep, root: base},
		{name: "relative", raw: "private-recording-root", invalid: true},
		{name: "whitespace is not opt-out", raw: " ", invalid: true},
		{name: "filesystem root", raw: fsRoot, invalid: true},
		{name: "alias for filesystem root", raw: fsRoot + "." + sep, invalid: true},
		{name: "parent traversal", raw: base + sep + "private-recording-root" + sep + "..", invalid: true},
		{name: "NUL", raw: base + sep + "private-recording-root\x00", invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := loadRecordingConfig(tc.raw)
			if tc.invalid {
				if err == nil || !strings.Contains(err.Error(), recordingRootEnv) || strings.Contains(err.Error(), "private-recording-root") {
					t.Fatalf("expected a recording configuration error without path details, got %v", err)
				}
				if got != (httpapi.MediaConfig{}) {
					t.Fatalf("invalid configuration did not fail closed: %+v", got)
				}
				return
			}
			if err != nil || got.RecordingRoot != tc.root {
				t.Fatalf("loadRecordingConfig = %+v, %v; want root %q", got, err, tc.root)
			}
		})
	}
}

func TestConfigureRecordingOptIn(t *testing.T) {
	t.Run("empty root leaves health-only server available", func(t *testing.T) {
		t.Setenv(recordingRootEnv, "")
		handler, closeDB, err := configure("", "")
		if err != nil || handler == nil || closeDB == nil {
			t.Fatalf("expected health-only server without recording configuration, got %v", err)
		}
		defer closeDB()
	})
	t.Run("invalid root is rejected before database setup", func(t *testing.T) {
		t.Setenv(recordingRootEnv, "private-recording-root")
		handler, closeDB, err := configure("", "invalid DSN")
		if err == nil || !strings.Contains(err.Error(), recordingRootEnv) || handler != nil || closeDB != nil {
			t.Fatalf("expected recording configuration to be rejected first, got %v", err)
		}
	})
	t.Run("opt-in requires a database", func(t *testing.T) {
		t.Setenv(recordingRootEnv, t.TempDir())
		handler, closeDB, err := configure("", "")
		if err == nil || !strings.Contains(err.Error(), "ZEROHOME_MYSQL_DSN") || handler != nil || closeDB != nil {
			t.Fatalf("expected opt-in without database to be rejected, got %v", err)
		}
	})
}
