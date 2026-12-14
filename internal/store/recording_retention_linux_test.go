package store

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/recording"
)

func retentionStore(t *testing.T, root, path string) Store {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"local": map[string]string{"path": path}})
	if err != nil {
		t.Fatal(err)
	}
	s := testStore(t, step{kind: "query", query: selectCameraRecordingDirectory, args: []any{int64(7)},
		data: [][]driver.Value{{nil, int64(1), "local", raw}}})
	s.RecordingRoot = root
	return s
}

func TestPreviewRecordingRetention(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "7")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	const served = "20240101T000000Z-AAAAAAAAAAAAAAAAAAAAAAAAAA.mp4"
	const creating = "20240101T000000Z-BBBBBBBBBBBBBBBBBBBBBBBBBB.mp4"
	const idle = "20240101T000000Z-CCCCCCCCCCCCCCCCCCCCCCCCCC.mp4"
	all := []string{served, creating, idle}
	asOf := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	old := asOf.Add(-24 * time.Hour)
	for _, id := range all {
		path := filepath.Join(dir, id)
		if err := os.WriteFile(path, []byte("clip"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatal(err)
		}
	}
	admin := Principal{UserID: 1, Role: "admin"}
	failed := errors.New("snapshot unavailable")
	empty := []string{}
	for _, tc := range []struct {
		name               string
		camera             int64
		serving, creating  []string
		sourceErr, wantErr error
		want               []string
	}{
		{"both active", 7, []string{served}, []string{creating}, nil, nil, []string{idle}},
		{"known idle", 7, empty, empty, nil, nil, all},
		{"unknown readers", 7, nil, empty, nil, recording.ErrRetentionPolicy, nil},
		{"unknown writers", 7, []string{served}, nil, nil, recording.ErrRetentionPolicy, nil},
		{"wrong camera", 8, empty, empty, nil, recording.ErrRetentionPolicy, nil},
		{"partial snapshot", 7, empty, empty, failed, failed, nil},
		{"invalid writer", 7, empty, []string{"../bad.mp4"}, nil, recording.ErrRetentionPolicy, nil},
		{"combined limit", 7, make([]string, 1024), []string{creating}, nil, recording.ErrRetentionLimit, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := retentionStore(t, root+"/.", dir)
			source := func(ctx context.Context, r string, id int64) (recording.ActivitySnapshot, error) {
				if r != root || id != 7 || ctx != t.Context() {
					t.Fatal("wrong snapshot scope")
				}
				return recording.ActivitySnapshot{CameraID: tc.camera, Serving: tc.serving, Creating: tc.creating}, tc.sourceErr
			}
			rows, err := s.PreviewRecordingRetention(t.Context(), admin, 7, asOf, time.Hour, source)
			if !errors.Is(err, tc.wantErr) || err != nil && rows != nil {
				t.Fatalf("got %v, %v; want %v", rows, err, tc.wantErr)
			}
			var ids []string
			for _, row := range rows {
				ids = append(ids, row.ID)
			}
			if !slices.Equal(ids, tc.want) {
				t.Fatalf("got %v, want %v", ids, tc.want)
			}
		})
	}
	for _, id := range all {
		if data, err := os.ReadFile(filepath.Join(dir, id)); err != nil || string(data) != "clip" {
			t.Fatalf("clip changed: %s, %v", id, err)
		}
	}
}

func TestPreviewRecordingRetentionScope(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "7")
	if err := os.Symlink(t.TempDir(), dir); err != nil {
		t.Fatal(err)
	}
	admin := Principal{UserID: 1, Role: "admin"}
	check := func(s Store, p Principal, source RecordingActivitySource, want error) {
		t.Helper()
		rows, err := s.PreviewRecordingRetention(t.Context(), p, 7, time.Now(), time.Hour, source)
		if rows != nil || !errors.Is(err, want) {
			t.Fatalf("got %v, %v; want nil, %v", rows, err, want)
		}
	}
	unexpected := func(context.Context, string, int64) (recording.ActivitySnapshot, error) {
		t.Fatal("unexpected activity lookup")
		return recording.ActivitySnapshot{}, nil
	}
	check(Store{RecordingRoot: root}, admin, nil, recording.ErrRetentionPolicy)
	check(Store{RecordingRoot: root}, Principal{UserID: 1}, unexpected, ErrForbidden)
	check(Store{}, admin, unexpected, ErrRecordingNotConfigured)
	check(retentionStore(t, root, root+"/8"), admin, unexpected, ErrRecordingNotConfigured)
	check(retentionStore(t, root, dir), admin, func(context.Context, string, int64) (recording.ActivitySnapshot, error) {
		return recording.ActivitySnapshot{CameraID: 7, Serving: []string{}, Creating: []string{}}, nil
	}, recording.ErrDirectory)
}
