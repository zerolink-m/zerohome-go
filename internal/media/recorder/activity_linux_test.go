package recorder

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/recording"
)

func TestWriterPublicationActivity(t *testing.T) {
	root, dir := scratch(t)
	program := filepath.Join(t.TempDir(), "ffmpeg")
	if err := os.WriteFile(program, []byte(syntheticRemux), 0700); err != nil {
		t.Fatal(err)
	}
	external := recording.ActivitySnapshot{CameraID: 42, Serving: []string{"reader.mp4"}, Creating: []string{"external.mp4"}}
	snapshot := func() recording.ActivitySnapshot {
		t.Helper()
		a, err := WithLocalWriters(root, 42, external)
		if err != nil || !slices.Equal(a.Serving, external.Serving) || !slices.Contains(a.Creating, "external.mp4") {
			t.Fatalf("activity = %+v, %v", a, err)
		}
		return a
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	// Keep the first writer in its publication guard while a second writer
	// links a different output for the very same camera.
	ready := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, err := recordGuarded(ctx, root+"/.", 42, framingFixture(), program, runTimeout, func(runCtx context.Context, link func() error) error {
			close(ready)
			<-runCtx.Done()
			return link()
		})
		done <- err
		close(done)
	}()
	select {
	case err := <-done:
		t.Fatalf("guard not reached: %v", err)
	case <-ready:
	}
	defer func() { cancel(); <-done }()
	first := snapshot()
	if len(first.Creating) != 2 {
		t.Fatal(first)
	}
	for _, tc := range []struct {
		root   string
		camera int64
		a      recording.ActivitySnapshot
		want   error
	}{
		{root, 42, recording.ActivitySnapshot{CameraID: 42, Serving: []string{}}, recording.ErrRetentionPolicy},
		{root, 42, recording.ActivitySnapshot{CameraID: 42, Creating: []string{}}, recording.ErrRetentionPolicy},
		{root, 42, recording.ActivitySnapshot{CameraID: 42, Serving: []string{}, Creating: make([]string, 1024)}, recording.ErrRetentionLimit},
		{root, 43, external, recording.ErrRetentionPolicy},
		{root + "/42/..", 42, external, recording.ErrRetentionPolicy},
	} {
		a, err := WithLocalWriters(tc.root, tc.camera, tc.a)
		if !errors.Is(err, tc.want) || a.CameraID != 0 || a.Serving != nil || a.Creating != nil {
			t.Fatalf("unexpected snapshot %+v: %v", a, err)
		}
	}
	assertEmpty(t, dir)
	var linked string
	id, err := recordGuarded(ctx, root, 42, framingFixture(), program, runTimeout, func(_ context.Context, link func() error) error {
		before := snapshot()
		if len(before.Creating) != 3 {
			t.Fatal(before)
		}
		assertEmpty(t, dir)
		if err := link(); err != nil {
			return err
		}
		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) != 1 {
			t.Fatal(entries, err)
		}
		linked = entries[0].Name()
		after := snapshot()
		if !slices.Equal(before.Creating, after.Creating) || !slices.Contains(after.Creating, linked) || slices.Contains(first.Creating, linked) {
			t.Fatalf("before=%v after=%v linked=%s", before, after, linked)
		}
		ids, err := after.ActiveIDs(42)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := recording.RetentionCandidates(ctx, root, 42, recording.RetentionPolicy{AsOf: time.Now().Add(24 * time.Hour), MaxAge: time.Hour, ActiveIDs: ids})
		if err != nil || len(rows) != 0 {
			t.Fatal(rows, err)
		}
		return nil
	})
	if err != nil || id != linked || !slices.Equal(snapshot().Creating, first.Creating) {
		t.Fatal(id, err)
	}
	cancel()
	err = <-done
	if !errors.Is(err, context.Canceled) || !slices.Equal(snapshot().Creating, []string{"external.mp4"}) {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 || entries[0].Name() != linked {
		t.Fatal(entries, err)
	}
}
