package relay

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/fmp4"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
)

func TestRelayRoundTrip(t *testing.T) {
	movie, err := base64.StdEncoding.DecodeString(roundTripMovie)
	if err != nil {
		t.Fatal(err)
	}
	var splitter fmp4.Splitter
	fragments, err := splitter.Feed(movie)
	if err != nil {
		t.Fatal(err)
	}
	init, ok := splitter.Init()
	if !ok || len(fragments) != 5 {
		t.Fatalf("bad fMP4 fixture: init ready = %t, fragment count = %d", ok, len(fragments))
	}

	const cameraA, cameraB = 41, 97
	const secret = "roundtrip-secret"
	const resetReason = "generation"
	old, resumed, other := newPipeMedia(), newPipeMedia(), newPipeMedia()
	var firstOpen sync.Once
	var firstCtx context.Context
	server := SubscriptionServer{
		NodeID: "owner", Secret: secret, MaxChannels: 2,
		Owns: func(_ context.Context, id uint32) bool { return id == cameraA || id == cameraB },
		OpenMedia: func(ctx context.Context, id uint32) (MediaSubscription, MediaSnapshot, error) {
			snapshot := MediaSnapshot{Init: init, State: StateOnline}
			if id == cameraB {
				snapshot.GOP = fragments[1:2]
				return other, snapshot, nil
			}
			first := false
			firstOpen.Do(func() { first, firstCtx = true, ctx })
			if first {
				snapshot.GOP = fragments[:1]
				return old, snapshot, nil
			}
			if ctx == firstCtx {
				// The server may try to reopen on its own after RESET. Only
				// the client's SUBSCRIBE cancels this attempt and opens with
				// a fresh context, so automatic server replay can't pass this test.
				<-ctx.Done()
				return nil, MediaSnapshot{}, ctx.Err()
			}
			snapshot.GOP = fragments[2:3]
			return resumed, snapshot, nil
		},
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()
	serverDone := make(chan error, 1)
	go func() { serverDone <- server.Serve(ctx, serverConn) }()
	client, err := NewClientStream(clientConn, "puller", secret, func(conn net.Conn) error {
		if conn != clientConn {
			return errors.New("not the isolated test pipe")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	a, err := client.Subscribe(cameraA)
	if err != nil {
		t.Fatal(err)
	}
	b, err := client.Subscribe(cameraB)
	if err != nil {
		t.Fatal(err)
	}
	if a.channel == 0 || b.channel == 0 || a.channel == b.channel {
		t.Fatalf("expected distinct media channels, got %d and %d", a.channel, b.channel)
	}
	wantFrame := func(sub *ClientSubscription, kind uint8, payload []byte) Frame {
		t.Helper()
		frame, err := sub.Next(ctx)
		checkFrame(t, frame, err, Frame{Type: kind, Channel: sub.channel, Payload: payload})
		return frame
	}

	hub := ingest.New(0, 0)
	generation := hub.Reset(nil)
	viewer := hub.Subscribe(false)
	defer viewer.Close()
	feedA := func(kind uint8, payload []byte) {
		t.Helper()
		var receivedInit, receivedFragment []byte
		frame := wantFrame(a, kind, payload)
		if frame.Type == TypeInit {
			receivedInit = frame.Payload
		} else {
			receivedFragment = frame.Payload
		}
		if err := hub.FeedRemote(generation, receivedInit, receivedFragment); err != nil {
			t.Fatalf("feed remote camera %d: %v", cameraA, err)
		}
		if got, err := viewer.Next(ctx); err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("camera %d hub delivered %d bytes, want %d (err %v)", cameraA, len(got), len(payload), err)
		}
	}

	wantFrame(a, TypeState, []byte(StateOnline))
	feedA(TypeInit, init)
	wantFrame(b, TypeState, []byte(StateOnline))
	wantFrame(b, TypeInit, init)
	wantFrame(b, TypeFragment, fragments[1])
	feedA(TypeFragment, fragments[0])

	publishPipeItem(t, old, pipeMediaItem{err: &MediaReset{Reason: resetReason}})
	reset := wantFrame(a, TypeReset, []byte(resetReason))
	resetErr := &MediaReset{Reason: string(reset.Payload)}
	generation = hub.Reset(resetErr)
	if _, err := viewer.Next(ctx); !errors.Is(err, resetErr) {
		t.Fatalf("old ingest viewer did not end on reset: %v", err)
	}
	viewer = hub.Subscribe(false)
	defer viewer.Close()

	// The same client subscription resumes on its existing connection.
	wantFrame(a, TypeState, []byte(StateOnline))
	feedA(TypeInit, init)
	feedA(TypeFragment, fragments[2])
	publishPipeItem(t, resumed, pipeMediaItem{MediaEvent: MediaEvent{Data: fragments[4]}})
	feedA(TypeFragment, fragments[4])

	a.Close()
	awaitRelay(t, resumed.closed)
	// Camera B still delivers live media without any reset, re-init or resubscribe.
	publishPipeItem(t, other, pipeMediaItem{MediaEvent: MediaEvent{Data: fragments[3]}})
	wantFrame(b, TypeFragment, fragments[3])
	client.Close()
	if err := awaitRelay(t, serverDone); err != nil {
		t.Fatalf("serve: %v", err)
	}
	awaitRelay(t, other.closed)
}

// A self-contained fMP4 fixture embedded to avoid requiring FFmpeg at test time.
// Generated with: ffmpeg -f lavfi -i color=black:size=16x16:rate=1 -frames:v 5
// -an -threads 1 -c:v mpeg4 -g 1 -movflags frag_keyframe+empty_moov+default_base_moof+skip_trailer -f mp4 pipe:1
const roundTripMovie = `
AAAAHGZ0eXBpc281AAACAGlzbzVpc282bXA0MQAAAyxtb292AAAAbG12aGQAAAAAAAAAAAAAAAAA
AAPoAAAAAAABAAABAAAAAAAAAAAAAAAAAQAAAAAAAAAAAAAAAAAAAAEAAAAAAAAAAAAAAAAAAEAA
AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAACAAACL3RyYWsAAABcdGtoZAAAAAMAAAAAAAAA
AAAAAAEAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAQAAAAAAAAAAAAAAAAAAAAEAAAAAAAAAAAAA
AAAAAEAAAAAAEAAAABAAAAAAActtZGlhAAAAIG1kaGQAAAAAAAAAAAAAAAAAAEAAAAAAAFXEAAAA
AAAtaGRscgAAAAAAAAAAdmlkZQAAAAAAAAAAAAAAAFZpZGVvSGFuZGxlcgAAAAF2bWluZgAAABR2
bWhkAAAAAQAAAAAAAAAAAAAAJGRpbmYAAAAcZHJlZgAAAAAAAAABAAAADHVybCAAAAABAAABNnN0
YmwAAADqc3RzZAAAAAAAAAABAAAA2m1wNHYAAAAAAAAAAQAAAAAAAAAAAAAAAAAAAAAAEAAQAEgA
AABIAAAAAAAAAAETTGF2YzYyLjExLjEwMCBtcGVnNAAAAAAAAAAAAAAAAAAY//8AAABgZXNkcwAA
AAADgICATwABAASAgIBBIBEAAAAAAw1AAAMNQAWAgIAvAAABsAEAAAG1iRMAAAEAAAABIADEjYgA
DQCEAhRjAAABskxhdmM2Mi4xMS4xMDAGgICAAQIAAAAQcGFzcAAAAAEAAAABAAAAFGJ0cnQAAAAA
AAMNQAADDUAAAAAQc3R0cwAAAAAAAAAAAAAAEHN0c2MAAAAAAAAAAAAAABRzdHN6AAAAAAAAAAAA
AAAAAAAAEHN0Y28AAAAAAAAAAAAAAChtdmV4AAAAIHRyZXgAAAAAAAAAAQAAAAEAAAAAAAAAAAAA
AAAAAABhdWR0YQAAAFltZXRhAAAAAAAAACFoZGxyAAAAAAAAAABtZGlyYXBwbAAAAAAAAAAAAAAA
ACxpbHN0AAAAJKl0b28AAAAcZGF0YQAAAAEAAAAATGF2ZjYyLjMuMTAwAAAAaG1vb2YAAAAQbWZo
ZAAAAAAAAAABAAAAUHRyYWYAAAAcdGZoZAACADgAAAABAABAAAAAABEBAQAAAAAAFHRmZHQBAAAA
AAAAAAAAAAAAAAAYdHJ1bgAAAAUAAAABAAAAcAIAAAAAAAAZbWRhdAAAAbMAEAcAAAG2FgUYI9t+
AAAAaG1vb2YAAAAQbWZoZAAAAAAAAAACAAAAUHRyYWYAAAAcdGZoZAACADgAAAABAABAAAAAABEB
AQAAAAAAFHRmZHQBAAAAAAAAAAAAQAAAAAAYdHJ1bgAAAAUAAAABAAAAcAIAAAAAAAAZbWRhdAAA
AbMAEEcAAAG2FgUYI9t+AAAAaG1vb2YAAAAQbWZoZAAAAAAAAAADAAAAUHRyYWYAAAAcdGZoZAAC
ADgAAAABAABAAAAAABEBAQAAAAAAFHRmZHQBAAAAAAAAAAAAgAAAAAAYdHJ1bgAAAAUAAAABAAAA
cAIAAAAAAAAZbWRhdAAAAbMAEIcAAAG2FgUYI9t+AAAAaG1vb2YAAAAQbWZoZAAAAAAAAAAEAAAA
UHRyYWYAAAAcdGZoZAACADgAAAABAABAAAAAABEBAQAAAAAAFHRmZHQBAAAAAAAAAAAAwAAAAAAY
dHJ1bgAAAAUAAAABAAAAcAIAAAAAAAAZbWRhdAAAAbMAEMcAAAG2FgUYI9t+AAAAaG1vb2YAAAAQ
bWZoZAAAAAAAAAAFAAAAUHRyYWYAAAAcdGZoZAACADgAAAABAABAAAAAABEBAQAAAAAAFHRmZHQB
AAAAAAAAAAABAAAAAAAYdHJ1bgAAAAUAAAABAAAAcAIAAAAAAAAZbWRhdAAAAbMAEQcAAAG2FgUY
I9t+`
