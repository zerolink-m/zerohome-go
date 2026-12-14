package relay_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/recording"
	"github.com/zerolink-m/zerohome-go/internal/cluster/runtime"
	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/recorder"
	media "github.com/zerolink-m/zerohome-go/internal/media/relay"
)

func TestRecordingRelayWorkerLifecycle(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "7")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		h := ingest.New(0, 0)
		r := &repository{hub: h}
		runner, err := worker.New(r, worker.Config{NodeID: "node", TTL: 4 * time.Second, RenewInterval: time.Second, StopTimeout: 2 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		a, incoming, _ := pipeAdapter(t, r)
		// Stay below rotation: cancellation must discard the partial clip without remuxing.
		limits := recorder.Rotation{TargetDuration: time.Second, MaxBytes: 4096, MaxClips: 1}
		factory, err := recording.WithRecording(a.Run, "node", root, map[int64]*ingest.Hub{7: h}, map[int64]bool{7: true}, limits, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		key := worker.Key{Function: "ingest", ResourceID: 7}
		for i, mode := range []string{"replaced", "renewed"} {
			r.mode = mode
			gen := h.Reset(nil)
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			done := make(chan error, 1)
			go func() { done <- runner.Run(ctx, key, runtime.TaskHooks(factory, cancel)) }()
			synctest.Wait()
			select {
			case err := <-done:
				t.Fatalf("%s: early exit: %v", mode, err)
			default:
			}
			if !r.accepting || h.Viewers() != 1 {
				t.Fatalf("%s: expected relay accepting and only recorder subscribed, got %v/%d", mode, r.accepting, h.Viewers())
			}
			marker := byte(2*i + 1)
			if err := h.Feed(gen, timedMedia(marker, true)); err != nil {
				t.Fatal(err)
			}
			peer := subscribe(t, incoming, marker)
			synctest.Wait()
			if err := runner.Run(ctx, key, runtime.TaskHooks(factory, cancel)); err != worker.ErrBusy {
				t.Fatalf("duplicate worker: %v", err)
			}
			if r.acquisitions != int64(i+1) || h.Viewers() != 2 {
				t.Fatalf("%s: acquisitions=%d viewers=%d", mode, r.acquisitions, h.Viewers())
			}
			want := worker.ErrLeaseLost
			if mode == "renewed" {
				time.Sleep(5 * time.Second) // Fake time, beyond the initial grant.
				want = context.Canceled
			}
			if err := h.Feed(gen, timedMedia(marker+1, false)); err != nil {
				t.Fatal(err)
			}
			if f, err := media.ReadFrame(peer); err != nil || f.Type != media.TypeFragment || f.Payload[len(f.Payload)-1] != marker+1 {
				t.Fatalf("%s live fragment: %v, %v", mode, f, err)
			}
			synctest.Wait()
			if mode == "renewed" {
				cancel(nil)
			}
			if err := <-done; err != want {
				t.Fatalf("%s: worker returned %v, want %v", mode, err, want)
			}
			closed(t, peer)
			if r.accepting || h.Viewers() != 0 || r.releases != i || h.Generation().ID != gen {
				t.Fatalf("%s: accepting=%v viewers=%d releases=%d generation=%d", mode, r.accepting, h.Viewers(), r.releases, h.Generation().ID)
			}
			if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
				t.Fatalf("partial recording: %v, %v", entries, err)
			}
		}
	})
}

// One video track at 1000 ticks/s. The marker doubles as the decode timestamp.
func timedMedia(marker byte, withInit bool) []byte {
	box := func(kind string, parts ...[]byte) []byte {
		payload := bytes.Join(parts, nil)
		size := binary.BigEndian.AppendUint32(nil, uint32(8+len(payload)))
		return append(append(size, kind...), payload...)
	}
	words := func(values ...uint32) []byte {
		var b []byte
		for _, v := range values {
			b = binary.BigEndian.AppendUint32(b, v)
		}
		return b
	}
	var data []byte
	if withInit {
		track := box("trak", box("tkhd", words(0, 0, 0, 1)), box("mdia", box("mdhd", words(0, 0, 0, 1000)), box("hdlr", words(0, 0), []byte("vide"))))
		data = append(box("ftyp", []byte("isom")), box("moov", track)...)
	}
	traf := box("traf", box("tfhd", words(0, 1)), box("tfdt", words(0, uint32(marker))))
	data = append(data, box("moof", traf)...)
	return append(data, box("mdat", []byte{marker})...)
}
