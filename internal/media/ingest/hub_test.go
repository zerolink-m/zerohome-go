package ingest

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"testing"
	"time"
)

func mediaBox(kind string, payload []byte) []byte {
	b := make([]byte, 8, 8+len(payload))
	binary.BigEndian.PutUint32(b, uint32(8+len(payload)))
	copy(b[4:], kind)
	return append(b, payload...)
}

func mediaFragment(payload string, sync bool) []byte {
	fields := []byte{0, 0, 0, 4, 0, 0, 0, 1, 0, 0, 0, 0}
	if !sync {
		fields[9] = 1
	}
	return append(mediaBox("moof", mediaBox("traf", mediaBox("trun", fields))), mediaBox("mdat", []byte(payload))...)
}

func TestHubLatestGOPAndGeneration(t *testing.T) {
	h := New(1024, 1024)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	init := mediaBox("ftyp", nil)
	old, first, next := mediaFragment("old", true), mediaFragment("first", true), mediaFragment("next", false)
	generation := h.Reset(nil)
	if err := h.Feed(generation, bytes.Join([][]byte{init, old, first, next}, nil)); err != nil {
		t.Fatal(err)
	}
	s := h.Subscribe(true)
	defer s.Close()
	for _, want := range [][]byte{init, first, next} {
		got, err := s.Next(ctx)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("invalid replay: %v", err)
		}
		got[0] ^= 0xff // no viewer may mutate data delivered to later subscribers
	}
	peer := h.Subscribe(true)
	defer peer.Close()
	if got, err := peer.Next(ctx); err != nil || !bytes.Equal(got, init) {
		t.Fatalf("shared buffer mutated: %v", err)
	}
	if newGeneration := h.Reset(io.ErrUnexpectedEOF); newGeneration == generation || h.Viewers() != 0 {
		t.Fatal("old generation still active")
	}
	if _, err := s.Next(ctx); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("wrong restart reason %v", err)
	}
	if err := h.Feed(generation, init); !errors.Is(err, ErrStaleProducer) {
		t.Fatalf("previous producer accepted: %v", err)
	}
}

func TestHubRemoteSource(t *testing.T) {
	h := New(1024, 1024)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	init := mediaBox("ftyp", nil)
	fragment := mediaFragment("remote", true)
	expected := bytes.Clone(fragment)
	if err := h.FeedRemote(0, init, fragment); err != nil {
		t.Fatal(err)
	}
	fragment[0] ^= 0xff
	if err := h.Feed(0, init); !errors.Is(err, ErrMixedProducers) {
		t.Fatalf("accepted concurrent local producer: %v", err)
	}
	s := h.Subscribe(true)
	defer s.Close()
	for _, want := range [][]byte{init, expected} {
		if got, err := s.Next(ctx); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("unexpected data after remote publish: %v", err)
		}
	}
	gen := h.Reset(nil)
	if err := h.FeedRemote(0, init, fragment); !errors.Is(err, ErrStaleProducer) {
		t.Fatalf("accepted stale remote producer: %v", err)
	}
	if err := h.Feed(gen, init); err != nil {
		t.Fatal(err)
	}
	if err := h.FeedRemote(gen, init, fragment); !errors.Is(err, ErrMixedProducers) {
		t.Fatalf("accepted concurrent remote producer: %v", err)
	}
}

func TestHubIsolatesSlowConsumer(t *testing.T) {
	init, fragment := mediaBox("ftyp", nil), mediaFragment("live", true)
	h := New(1024, len(init)+len(fragment))
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	fast, slow := h.Subscribe(true), h.Subscribe(true)
	defer fast.Close()
	defer slow.Close()
	if err := h.Feed(0, bytes.Join([][]byte{init, fragment}, nil)); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if _, err := fast.Next(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.Feed(0, fragment); err != nil {
		t.Fatal(err)
	}
	if _, err := slow.Next(ctx); !errors.Is(err, ErrOverflow) || h.Viewers() != 1 {
		t.Fatalf("overflow not isolated: %v", err)
	}
	if b, err := fast.Next(ctx); err != nil || !bytes.Equal(b, fragment) {
		t.Fatalf("fast viewer stopped: %v", err)
	}
	cancel()
	if _, err := fast.Next(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled read blocked: %v", err)
	}
}
