package recorder

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
)

func TestRotationBoundaries(t *testing.T) {
	init := framingFixture()[:32:32]
	box := func(kind string, data []byte) []byte {
		b := binary.BigEndian.AppendUint32(nil, uint32(8+len(data)))
		return append(append(b, kind...), data...)
	}
	fragment := func(marker byte, nonSync bool) []byte {
		flags := []byte{0, 0, 0, 4, 0, 0, 0, 1, 0, 0, 0, 0}
		if nonSync {
			flags[9] = 1
		}
		moof := box("moof", box("traf", box("trun", flags)))
		return append(moof, box("mdat", []byte{marker})...)
	}
	a, b, c := fragment('a', false), fragment('b', true), fragment('c', false)
	one := len(init) + len(a)
	for _, tc := range []struct {
		name      string
		limits    Rotation
		fragments [][]byte
		want      []string
		wantErr   error
	}{
		{"sync and tail", Rotation{TargetFragments: 1, MaxBytes: 1024, MaxClips: 3}, [][]byte{b, a, b, c}, []string{"ab", "c"}, nil},
		{"byte rotation", Rotation{TargetFragments: 10, MaxBytes: one, MaxClips: 3}, [][]byte{a, c}, []string{"a", "c"}, nil},
		{"clip limit", Rotation{TargetFragments: 1, MaxBytes: 1024, MaxClips: 1}, [][]byte{a, c}, []string{"a"}, nil},
		{"oversized GOP", Rotation{TargetFragments: 1, MaxBytes: one, MaxClips: 3}, [][]byte{a, b}, nil, ErrInput},
		{"oversized fragment", Rotation{TargetFragments: 1, MaxBytes: one - 1, MaxClips: 3}, [][]byte{a}, nil, ErrInput},
		{"no sync", Rotation{TargetFragments: 1, MaxBytes: 1024, MaxClips: 3}, [][]byte{b}, nil, ErrInput},
		{"malformed tail", Rotation{TargetFragments: 1, MaxBytes: 1024, MaxClips: 3}, [][]byte{a, c, b[:10]}, []string{"a"}, ErrInput},
		{"trailer", Rotation{TargetFragments: 1, MaxBytes: 1024, MaxClips: 3}, [][]byte{a, box("mfra", []byte{1})}, []string{"a"}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := ingest.New(0, 0)
			gen := h.Reset(nil)
			sub := h.Subscribe(true)
			defer sub.Close()
			for _, f := range tc.fragments {
				if err := h.FeedRemote(gen, init, f); err != nil {
					t.Fatal(err)
				}
			}
			gen = h.Reset(nil)
			if err := h.FeedRemote(gen, init, c); err != nil {
				t.Fatal(err)
			}
			var got int
			ids, err := tc.limits.consume(t.Context(), sub, func(clip []byte) (string, error) {
				if got >= len(tc.want) {
					t.Fatal("unexpected publication")
				}
				want := bytes.Clone(init)
				for _, m := range []byte(tc.want[got]) {
					want = append(want, fragment(m, m == 'b')...)
				}
				if !bytes.Equal(clip, want) || !validSource(clip) {
					t.Fatalf("clip %d: %x; want %x", got, clip, want)
				}
				got++
				return tc.want[got-1], nil
			})
			if !errors.Is(err, tc.wantErr) || len(ids) != len(tc.want) || got != len(tc.want) {
				t.Fatalf("got %v, %v; want %v, %v", ids, err, tc.want, tc.wantErr)
			}
		})
	}
}

func TestGenerationFailures(t *testing.T) {
	root, dir := scratch(t)
	src := framingFixture()
	limits := Rotation{TargetFragments: 1, MaxBytes: 1024, MaxClips: 3}
	for _, tc := range []struct {
		name string
		want error
	}{
		{"stale", ingest.ErrStaleProducer}, {"overflow", ingest.ErrOverflow}, {"canceled", context.Canceled}, {"invalid destination", ErrDestination}, {"invalid limits", ErrInput},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := ingest.New(0, len(src)-1)
			gen := h.Reset(nil)
			if err := h.Feed(gen, src); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			id := int64(42)
			r := limits
			switch tc.name {
			case "stale":
				h.Reset(nil)
			case "canceled":
				cancel()
			case "invalid destination":
				id++
			case "invalid limits":
				r.MaxBytes = MaxInputBytes + 1
			}
			ids, err := RecordGeneration(ctx, root, id, h, gen, r)
			if !errors.Is(err, tc.want) || len(ids) != 0 || h.Viewers() != 0 {
				t.Fatalf("got %v, %v, viewers=%d", ids, err, h.Viewers())
			}
		})
	}
	for _, changed := range []bool{false, true} {
		h := ingest.New(0, 0)
		gen := h.Reset(nil)
		sub := h.Subscribe(true)
		if err := h.FeedRemote(gen, src[:32], src[32:]); err != nil {
			t.Fatal(err)
		}
		want := errors.New("producer stopped")
		if changed {
			init := bytes.Clone(src[:32])
			init[10]++
			if err := h.FeedRemote(gen, init, src[32:]); err != nil {
				t.Fatal(err)
			}
			want = ErrInput
			h.Reset(nil)
		} else {
			h.Reset(want)
		}
		_, err := limits.consume(t.Context(), sub, func([]byte) (string, error) { t.Fatal("published pending clip"); return "", nil })
		sub.Close()
		if !errors.Is(err, want) {
			t.Fatalf("got %v, want %v", err, want)
		}
	}
	assertEmpty(t, dir)
}
