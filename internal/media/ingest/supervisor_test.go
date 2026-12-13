package ingest

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

func supervised(t *testing.T, run Runner) (*Manager, *Viewer) {
	t.Helper()
	m, err := NewSupervisedManager(run, 1, 0, RestartPolicy{
		Initial: time.Second, Max: 3 * time.Second, Stable: 10 * time.Second, MaxRetries: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	v, err := m.Attach(1, "synthetic")
	if err != nil {
		t.Fatal(err)
	}
	return m, v
}

func TestSupervisorBackoffAndStability(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var attempts []time.Duration
		m, v := supervised(t, func(ctx context.Context, h *Hub, gen uint64, _ string) error {
			attempts = append(attempts, time.Since(start))
			switch gen {
			case 1:
				return ErrProcessStart
			case 2:
				time.Sleep(10 * time.Second) // no media: no reset
				return ErrProcessFirstOutput
			case 3:
				return nil // premature EOF also backs off
			case 4:
				if err := h.Feed(gen, append(mediaBox("ftyp", nil), mediaFragment("ok", true)...)); err != nil {
					t.Error(err)
				}
				time.Sleep(10 * time.Second)
			}
			h.finishGeneration(gen, ErrProcessStalled) // built-in Runner also finishes
			return ErrProcessStalled
		})
		defer v.Close()
		time.Sleep(time.Minute)
		synctest.Wait()
		want := []time.Duration{0, 1, 13, 16, 27, 29, 32}
		for i := range want {
			want[i] *= time.Second
		}
		if !slices.Equal(attempts, want) || len(m.sources) != 0 {
			t.Fatalf("attempts %v, remaining sources %d", attempts, len(m.sources))
		}
		if _, err := v.Next(t.Context()); !errors.Is(err, ErrProcessStart) {
			t.Fatalf("first generation: %v", err)
		}
	})
}

func TestSupervisorRestartWaitsForReap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reap := make(chan struct{})
		var starts int
		m, old := supervised(t, func(ctx context.Context, h *Hub, gen uint64, _ string) error {
			starts++
			if gen == 1 {
				<-ctx.Done()
				<-reap
				return ctx.Err()
			}
			if err := h.Feed(gen-1, nil); !errors.Is(err, ErrStaleProducer) {
				t.Errorf("old generation: %v", err)
			}
			if err := h.Feed(gen, append(mediaBox("ftyp", nil), mediaFragment("new", true)...)); err != nil {
				t.Error(err)
			}
			<-ctx.Done()
			return ctx.Err()
		})
		defer old.Close()
		synctest.Wait()
		if !old.Restart() {
			t.Fatal("restart not accepted")
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		if starts != 1 {
			t.Fatal("replacement before reap")
		}
		if _, err := m.Attach(1, "synthetic"); err != ErrSourceChanging {
			t.Fatalf("attached to canceled run: %v", err)
		}
		if _, err := m.Attach(2, "other"); err != ErrSourceLimit {
			t.Fatalf("slot released: %v", err)
		}
		close(reap)
		synctest.Wait()
		fresh, err := m.Attach(1, "synthetic")
		if err != nil {
			t.Fatal(err)
		}
		defer fresh.Close()
		if fresh.Restart() {
			t.Fatal("restart during backoff")
		}
		if _, err := old.Next(t.Context()); !errors.Is(err, context.Canceled) {
			t.Fatalf("old viewer: %v", err)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if starts != 2 || old.Restart() {
			t.Fatal("replacement missing or stale restart accepted")
		}
		if _, err := fresh.Next(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := m.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestSupervisorCancelBackoff(t *testing.T) {
	for _, reason := range []string{"idle", "shutdown", "change"} {
		t.Run(reason, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				starts := 0
				m, old := supervised(t, func(context.Context, *Hub, uint64, string) error { starts++; return ErrProcessExit })
				synctest.Wait()
				waiting, err := m.Attach(1, "synthetic")
				if err != nil {
					t.Fatal(err)
				}
				defer waiting.Close()
				old.Close()
				switch reason {
				case "idle":
					waiting.Close()
				case "shutdown":
					if err := m.Shutdown(t.Context()); err != nil {
						t.Fatal(err)
					}
				case "change":
					if _, err := m.Attach(1, "changed"); err != ErrSourceChanging {
						t.Fatal(err)
					}
				}
				synctest.Wait()
				if len(m.sources) != 0 {
					t.Fatal("backoff not canceled promptly")
				}
				if reason != "idle" {
					if _, err := waiting.Next(t.Context()); err != context.Canceled {
						t.Fatalf("waiting viewer: %v", err)
					}
				}
				time.Sleep(time.Minute)
				if starts != 1 {
					t.Fatal("retry after cancellation")
				}
			})
		})
	}
}

func TestSupervisorShutdownTimeoutKeepsOwnership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reap := make(chan struct{})
		starts := 0
		m, v := supervised(t, func(ctx context.Context, _ *Hub, _ uint64, _ string) error {
			starts++
			<-ctx.Done()
			<-reap
			return ErrProcessExit
		})
		defer v.Close()
		synctest.Wait()
		if !v.Restart() {
			t.Fatal("restart not accepted")
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := m.Shutdown(ctx); err != context.DeadlineExceeded {
			t.Fatalf("early shutdown: %v", err)
		}
		close(reap)
		if err := m.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		if starts != 1 {
			t.Fatal("replacement after shutdown")
		}
	})
}

func TestSupervisorTerminalErrors(t *testing.T) {
	if _, err := NewSupervisedManager(nil, 1, 0, RestartPolicy{}); err == nil {
		t.Fatal("accepted unbounded policy")
	}
	for _, reason := range []error{ErrInvalidRTSPURL, ErrStaleProducer, ErrMissingInit, context.Canceled} {
		synctest.Test(t, func(t *testing.T) {
			starts := 0
			_, v := supervised(t, func(context.Context, *Hub, uint64, string) error { starts++; return reason })
			defer v.Close()
			time.Sleep(time.Minute)
			synctest.Wait()
			if starts != 1 {
				t.Fatalf("retried %v", reason)
			}
		})
	}
}

func TestSupervisorDoesNotClaimExternalReset(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var replacement *Subscription
		starts := 0
		_, old := supervised(t, func(_ context.Context, h *Hub, _ uint64, _ string) error {
			starts++
			h.Reset(nil)
			replacement = h.Subscribe(true)
			return ErrProcessExit
		})
		defer old.Close()
		time.Sleep(time.Minute)
		synctest.Wait()
		if starts != 1 || replacement.closed != nil {
			t.Fatal("took over external generation")
		}
		replacement.Close()
	})
}
