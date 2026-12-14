package motion

import (
	"context"
	"errors"
	"io"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

func TestManagerConcurrentLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var m Manager
		if _, ok := m.Status(cameraID); ok {
			t.Fatal("unexpected initial status")
		}
		owner, loseLease := context.WithCancel(t.Context())
		defer loseLease()
		frames := sequence(func() Frame { return Frame{Width: 1, Height: 1, Pixels: []byte{7}} })
		cfg := setup(t, &fakeClock{now: epoch}, frames)
		entered := make(chan byte, 1)
		release := make(chan struct{})
		cfg.Detector = detectorFunc(func(ctx context.Context, f Frame) ([]Detection, error) {
			entered <- f.Pixels[0]
			<-ctx.Done()
			<-release
			return nil, ctx.Err()
		})
		results := make(chan error, 8)
		for range cap(results) {
			go func() {
				_, err := m.Start(owner, cameraID, cfg)
				results <- err
			}()
		}
		started := 0
		for range cap(results) {
			if err := <-results; err == nil {
				started++
			} else if err != ErrAlreadyRunning {
				t.Fatal(err)
			}
		}
		if started != 1 || <-entered != 7 {
			t.Fatalf("starts = %d or wrong detector input", started)
		}
		s, ok := m.Status(cameraID)
		if !ok || !s.Running || s.Stopping || s.Generation == 0 {
			t.Fatalf("active = %+v", s)
		}
		for range cap(results) {
			go func() { results <- m.Stop(t.Context(), cameraID, s.Generation) }()
		}
		go loseLease()
		synctest.Wait()
		if got, _ := m.Status(cameraID); !got.Running || !got.Stopping || len(results) != 0 {
			t.Fatalf("premature stop: %+v", got)
		}
		close(release)
		for range cap(results) {
			if err := <-results; err != nil {
				t.Fatal(err)
			}
		}
		got, _ := m.Status(cameraID)
		if got.Running || got.Stopping || got.Err != context.Canceled || frames.closed != 1 {
			t.Fatalf("joined = %+v, closes = %d", got, frames.closed)
		}
		if err := m.Stop(t.Context(), cameraID, s.Generation); err != nil {
			t.Fatal(err)
		}
	})
}

func TestManagerBoundedStopAndReplacement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var m Manager
		release := make(chan struct{})
		blocked := &source{next: func(ctx context.Context) (Frame, error) {
			<-ctx.Done()
			<-release
			return Frame{}, ctx.Err()
		}}
		fresh := &source{next: func(ctx context.Context) (Frame, error) {
			<-ctx.Done()
			return Frame{}, ctx.Err()
		}}
		cfg := setup(t, &fakeClock{now: epoch}, blocked, fresh)
		old, err := m.Start(t.Context(), cameraID, cfg)
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		short, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		for _, ctx := range []context.Context{short, t.Context()} {
			if err := m.Stop(ctx, cameraID, old); err != context.DeadlineExceeded {
				t.Fatalf("stop = %v", err)
			}
		}
		if _, err := m.Start(t.Context(), cameraID, cfg); err != ErrAlreadyRunning {
			t.Fatalf("overlapping start = %v", err)
		}
		close(release)
		if err := m.Stop(t.Context(), cameraID, old); err != nil || blocked.closed != 1 {
			t.Fatalf("rejoin = %v, closes = %d", err, blocked.closed)
		}
		owner, loseLease := context.WithCancel(t.Context())
		defer loseLease()
		current, err := m.Start(owner, cameraID, cfg)
		if err != nil || current == old {
			t.Fatalf("restart = %d, %v", current, err)
		}
		synctest.Wait()
		if err := m.Stop(t.Context(), cameraID, old); err != ErrStaleGeneration {
			t.Fatalf("stale stop = %v", err)
		}
		s, _ := m.Status(cameraID)
		if !s.Running || s.Stopping || s.Generation != current {
			t.Fatalf("replacement = %+v", s)
		}
		loseLease()
		<-s.Done
		if fresh.closed != 1 {
			t.Fatalf("owner cancellation closes = %d", fresh.closed)
		}
	})
}

func TestManagerIndependentCameras(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var m Manager
		cfg := setup(t, &fakeClock{now: epoch})
		cfg.LoadPreferences = func(ctx context.Context, id int64) ([]Preference, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		first, err := m.Start(t.Context(), 1, cfg)
		if err != nil {
			t.Fatal(err)
		}
		second, err := m.Start(t.Context(), 2, cfg)
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if err := m.Stop(t.Context(), 1, first); err != nil {
			t.Fatal(err)
		}
		if s, ok := m.Status(2); !ok || !s.Running || s.Stopping || s.Generation != second {
			t.Fatalf("unrelated camera = %+v", s)
		}
		if err := m.Stop(t.Context(), 2, second); err != nil {
			t.Fatal(err)
		}
	})
}

func TestManagerFailuresAndSourceRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var m Manager
		clock := &fakeClock{now: epoch}
		cfg := setup(t, clock, sequence(), sequence())
		cfg.RestartLimit = 2
		dead, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := m.Start(dead, cameraID, cfg); err != context.Canceled {
			t.Fatal(err)
		}
		if _, err := m.Start(t.Context(), cameraID, Config{}); err == nil {
			t.Fatal("accepted missing dependencies")
		}
		if _, ok := m.Status(cameraID); ok {
			t.Fatal("rejected start published status")
		}
		run := func() error {
			t.Helper()
			gen, err := m.Start(t.Context(), cameraID, cfg)
			if err != nil {
				t.Fatal(err)
			}
			s, _ := m.Status(cameraID)
			<-s.Done
			s, _ = m.Status(cameraID)
			if s.Generation != gen || s.Running {
				t.Fatalf("terminal = %+v", s)
			}
			return s.Err
		}
		if err := run(); !errors.Is(err, ErrSourceExhausted) || !errors.Is(err, io.EOF) || !slices.Equal(clock.delays, []time.Duration{time.Second}) {
			t.Fatalf("exhaustion = %v, delays = %v", err, clock.delays)
		}
		failure := errors.New("preferences unavailable")
		cfg.LoadPreferences = func(context.Context, int64) ([]Preference, error) { return nil, failure }
		if err := run(); !errors.Is(err, failure) {
			t.Fatalf("load = %v", err)
		}
		cfg.LoadPreferences = func(context.Context, int64) ([]Preference, error) { return nil, nil }
		if err := run(); err != nil {
			t.Fatalf("ineligible = %v", err)
		}
	})
}
