//go:build linux && staging_media

package main

import (
	"context"
	"errors"
	"io"
	"math"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/hls"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/stagingpipe"
)

const (
	startupTimeout  = 20 * time.Second
	progressTimeout = 10 * time.Second
	writeTimeout    = 2 * time.Second
	pollInterval    = 100 * time.Millisecond
)

var (
	errMediaStart    = errors.New("could not start fixture media")
	errMediaEnded    = errors.New("fixture media process ended")
	errSnapshot      = errors.New("could not collect fixture HLS snapshot")
	errReady         = errors.New("fixture media readiness timed out")
	errFragmentStall = errors.New("fixture fMP4 stopped advancing")
	errHLSStall      = errors.New("fixture HLS stopped advancing")
	errBridgeWrite   = errors.New("could not write fixture media pipe")
)

func produce(parent context.Context, out stagingpipe.WritePipe, run func(context.Context, *ingest.Hub, uint64) error) (result error) {
	startup := time.Now().Add(startupTimeout)
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	writer, err := stagingpipe.NewPipeWriter(ctx, out, writeTimeout)
	if err != nil {
		return errBridgeWrite
	}
	timeline, err := hls.New(stagingpipe.MaxAssets, 5)
	if err != nil {
		return errMediaStart
	}
	hub := ingest.New(0, 0)
	generation := hub.Reset(nil)
	sub := hub.Subscribe(false) // subscribe before starting either producer
	defer sub.Close()
	process, err := hls.StartProcess(ctx, timeline, hub, hls.ProcessOptions{
		ReadyTimeout: startupTimeout, StallTimeout: progressTimeout,
	})
	if err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return errMediaStart
	}
	// Either child ending is terminal and interrupts a blocked bridge write.
	// No more than one fMP4 record waits outside the bounded hub subscription.
	monitorDone := make(chan struct{})
	go func() {
		defer close(monitorDone)
		<-process.Done()
		cancel(errMediaEnded)
	}()
	ingestDone := make(chan struct{})
	go func() {
		defer close(ingestDone)
		_ = run(ctx, hub, generation)
		cancel(errMediaEnded)
	}()
	readDone := make(chan struct{})
	mp4 := make(chan stagingpipe.Record)
	go func() {
		defer close(readDone)
		kind := stagingpipe.Init
		for {
			data, err := sub.Next(ctx)
			if err != nil {
				cancel(errMediaEnded) // includes subscription overflow
				return
			}
			select {
			case mp4 <- stagingpipe.Record{Kind: kind, MP4: data}:
				kind = stagingpipe.Fragment
			case <-ctx.Done():
				return
			}
		}
	}()
	defer func() {
		cancel(nil)
		<-readDone
		<-ingestDone
		<-monitorDone // HLS Done closes only after child reaping and scratch cleanup
		// An expected consumer close or signal must not mask failed cleanup.
		// The HLS process returns plain context.Canceled for a normal stop,
		// and joins any scratch removal error onto it.
		if (errors.Is(result, syscall.EPIPE) || result == context.Canceled) && process.Wait() != context.Canceled {
			result = errMediaEnded
		}
	}()

	var fragment, hlsProgress time.Time
	checkProgress := func(now time.Time) error {
		switch {
		case fragment.IsZero() || hlsProgress.IsZero():
			if !now.Before(startup) {
				return errReady
			}
		case now.Sub(fragment) >= progressTimeout:
			return errFragmentStall
		case now.Sub(hlsProgress) >= progressTimeout:
			return errHLSStall
		}
		return nil
	}
	write := func(rec stagingpipe.Record) error {
		if err := checkProgress(time.Now()); err != nil {
			return err
		}
		if err := writer.Write(rec); err != nil {
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			return errors.Join(errBridgeWrite, err)
		}
		return checkProgress(time.Now())
	}
	poll := time.NewTicker(pollInterval)
	defer poll.Stop()
	var next uint64
	for {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		if err := checkProgress(time.Now()); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case rec := <-mp4:
			if err := write(rec); err != nil {
				return err
			}
			if rec.Kind == stagingpipe.Fragment {
				fragment = time.Now()
			}
		case <-poll.C:
			if fragment.IsZero() {
				continue
			}
			snap, following, err := collectSnapshot(timeline.Playlist(), next, process.OpenSegment)
			if err != nil {
				return errSnapshot
			}
			if snap == nil {
				continue
			}
			if err := write(stagingpipe.Record{Kind: stagingpipe.HLS, Snapshot: snap}); err != nil {
				return err
			}
			next, hlsProgress = following, time.Now()
		}
	}
}

// Collect only published assets from the existing HLS timeline/process. The
// stagingpipe writer performs full grammar, ordering and TS validation before
// sending anything. If eviction races collection, discard the entire batch.
func collectSnapshot(text string, previous uint64, open func(string) (*os.File, error)) (*stagingpipe.Snapshot, uint64, error) {
	if text == "" {
		return nil, previous, nil
	}
	if len(text) > stagingpipe.MaxPlaylistBytes {
		return nil, previous, errSnapshot
	}
	var first uint64
	var hasSequence bool
	var names [stagingpipe.MaxAssets]string
	var count int
	for line := range strings.SplitSeq(text, "\n") {
		line = strings.TrimSuffix(line, "\r")
		if seq, ok := strings.CutPrefix(line, "#EXT-X-MEDIA-SEQUENCE:"); ok {
			value, err := strconv.ParseUint(seq, 10, 64)
			if err != nil || hasSequence || strconv.FormatUint(value, 10) != seq {
				return nil, previous, errSnapshot
			}
			first, hasSequence = value, true
		}
		if line != "" && line[0] != '#' {
			if count == len(names) || len(line) > stagingpipe.MaxNameBytes || !strings.HasPrefix(line, "seg_") ||
				!strings.HasSuffix(line, ".ts") || strings.ContainsAny(line, "/\\%?#:") {
				return nil, previous, errSnapshot
			}
			names[count] = line
			count++
		}
	}
	if !hasSequence || count == 0 || first > math.MaxUint64-uint64(count) {
		return nil, previous, errSnapshot
	}
	next := first + uint64(count)
	if next < previous {
		return nil, previous, errSnapshot
	}
	if next == previous {
		return nil, previous, nil
	}
	snap := &stagingpipe.Snapshot{Playlist: text, Assets: make([]stagingpipe.Asset, 0, count)}
	for _, name := range names[:count] {
		f, err := open(name)
		if errors.Is(err, os.ErrNotExist) {
			return nil, previous, nil
		}
		if err != nil {
			return nil, previous, err
		}
		data, err := io.ReadAll(io.LimitReader(f, stagingpipe.MaxTSBytes+1))
		closeErr := f.Close()
		if err != nil || closeErr != nil || len(data) == 0 || len(data) > stagingpipe.MaxTSBytes {
			return nil, previous, errSnapshot
		}
		snap.Assets = append(snap.Assets, stagingpipe.Asset{Name: name, TS: data})
	}
	return snap, next, nil
}
