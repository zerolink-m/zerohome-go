package ingest

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"
)

func TestManagerSharesSourceAndWaitsForReap(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	started := make(chan uint64, 4)
	stopping := make(chan struct{}, 4)
	reap := make(chan struct{})
	payload := bytes.Join([][]byte{mediaBox("ftyp", nil), mediaFragment("test", true)}, nil)
	m := NewManager(func(ctx context.Context, h *Hub, generation uint64, _ string) error {
		started <- generation
		if err := h.Feed(generation, payload); err != nil {
			return err
		}
		<-ctx.Done()
		stopping <- struct{}{}
		<-reap
		return ctx.Err()
	}, 1, 0)
	defer m.Shutdown(ctx)
	defer close(reap)
	first, err := m.Attach(1, "source-a")
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	second, err := m.Attach(1, "source-a")
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	for _, v := range []*Viewer{first, second} {
		for range 2 {
			if _, err := v.Next(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
	select {
	case <-started:
		t.Fatal("same camera started twice")
	default:
	}
	if _, err := m.Attach(2, "source-b"); !errors.Is(err, ErrSourceLimit) {
		t.Fatalf("source limit: %v", err)
	}
	first.Close()
	select {
	case <-stopping:
		t.Fatal("canceled shared source with viewer still attached")
	default:
	}
	second.Close()
	select {
	case <-stopping:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := m.Attach(1, "source-a"); !errors.Is(err, ErrSourceChanging) {
		t.Fatalf("source overlap while reaping: %v", err)
	}
	if _, err := m.Attach(2, "source-b"); !errors.Is(err, ErrSourceLimit) {
		t.Fatalf("capacity released before reap: %v", err)
	}
}

func TestManagerShutdown(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	m := NewManager(func(ctx context.Context, _ *Hub, _ uint64, _ string) error { <-ctx.Done(); return ctx.Err() }, 2, 0)
	for _, id := range []int64{1, 2} {
		viewer, err := m.Attach(id, "source")
		if err != nil {
			t.Fatal(err)
		}
		defer viewer.Close()
	}
	if err := m.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.Shutdown(ctx); err != nil {
		t.Fatal("shutdown not idempotent")
	}
	if _, err := m.Attach(3, "source"); !errors.Is(err, ErrManagerClosed) {
		t.Fatalf("accepted late attachment: %v", err)
	}
}
