package webrtcpeer

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

type capture struct {
	video, audio         []time.Duration
	packets              [][]byte
	nextVideo, nextAudio time.Duration
	stall                time.Duration
}

func (c *capture) writeVideo(_ []byte, duration, gap time.Duration) error {
	c.nextVideo += gap
	c.video = append(c.video, c.nextVideo)
	c.nextVideo += duration
	return nil
}

func (c *capture) writeAudio(data []byte, gap time.Duration) error {
	c.nextAudio += gap
	c.audio = append(c.audio, c.nextAudio)
	c.nextAudio += AudioFrameDuration
	c.packets = append(c.packets, data)
	if len(c.audio) == 1 {
		time.Sleep(c.stall)
	}
	return nil
}

func TestPlaySharedOriginSilenceAndRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var c capture
		video := make(chan EncodedFrame)
		audio := make(chan []byte)
		done := make(chan error, 1)
		go func() { done <- play(t.Context(), &c, nil, nil, true, false, video, audio) }()
		audio <- []byte{1}
		time.Sleep(time.Second)
		if len(c.audio) != 0 {
			t.Fatal("audio ran ahead of first video")
		}
		start := time.Now()
		frame := EncodedFrame{[]byte{0}, 60 * time.Millisecond}
		video <- frame
		time.Sleep(30 * time.Millisecond)
		audio <- []byte{2}
		audio <- nil
		close(audio)
		video <- frame
		close(video)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if time.Since(start) != 120*time.Millisecond || len(c.video) != 2 || c.video[0] != 0 || c.video[1] != frame.Duration {
			t.Fatalf("video %v, elapsed %v", c.video, time.Since(start))
		}
		want := [][]byte{{1}, opusSilence, {2}, opusSilence, opusSilence, opusSilence}
		if len(c.audio) != len(want) {
			t.Fatalf("audio timestamps %v", c.audio)
		}
		for i, pkt := range want {
			if !bytes.Equal(pkt, c.packets[i]) || c.audio[i] != time.Duration(i)*AudioFrameDuration {
				t.Fatalf("audio #%d %x at %v", i, c.packets[i], c.audio[i])
			}
		}
	})
}

func TestPlayResyncAfterStall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := capture{stall: 250 * time.Millisecond}
		video := make(chan EncodedFrame, 2)
		for range 2 {
			video <- EncodedFrame{[]byte{0}, 40 * time.Millisecond}
		}
		close(video)
		if err := play(t.Context(), &c, nil, nil, true, false, video, nil); err != nil {
			t.Fatal(err)
		}
		if len(c.video) != 2 || c.video[1] != c.stall || len(c.audio) != 3 || c.audio[1] != c.stall || c.audio[2] != c.stall+AudioFrameDuration {
			t.Fatalf("after stall: video %v audio %v", c.video, c.audio)
		}
	})
}

func TestPlayShutdownBeforeVideo(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	video := make(chan EncodedFrame)
	if err := play(ctx, &capture{}, nil, nil, true, false, video, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	closed := make(chan struct{})
	close(closed)
	if err := play(t.Context(), &capture{}, closed, nil, true, false, video, nil); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func TestBacklogDropsWholePacketsAndRecoversAtKeyframe(t *testing.T) {
	now := time.Now()
	var a backlog
	for i := range 160 {
		a.push(audioFrame([]byte{byte(i)}), now, false)
	}
	if a.span != 3*time.Second || a.frames[0].Data[0] != 10 {
		t.Fatalf("hard backlog %v oldest %x", a.span, a.frames[0].Data)
	}
	a = backlog{}
	for i := range 32 {
		a.push(audioFrame([]byte{byte(i)}), now.Add(time.Duration(i/2)*burstGap), false)
	}
	if a.span != 540*time.Millisecond || a.frames[0].Data[0] != 5 {
		t.Fatalf("burst backlog %v oldest %x", a.span, a.frames[0].Data)
	}
	var v backlog
	for i := range 8 {
		v.push(EncodedFrame{[]byte{1}, 100 * time.Millisecond}, now.Add(time.Duration(i)*burstGap), true)
	}
	if len(v.frames) != 0 || !v.needKey {
		t.Fatal("kept undecodable interframes")
	}
	v.push(EncodedFrame{[]byte{0}, 100 * time.Millisecond}, now.Add(time.Second), true)
	if len(v.frames) != 1 || v.needKey {
		t.Fatal("did not resume at keyframe")
	}
}

func TestReplayBackpressuresBeyondLiveBacklog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var c capture
		video := make(chan EncodedFrame, 40)
		audio := make(chan []byte, 200)
		for i := range cap(video) {
			video <- EncodedFrame{[]byte{byte(i % 2)}, 100 * time.Millisecond}
		}
		for i := range cap(audio) {
			audio <- []byte{byte(i)}
		}
		close(video)
		close(audio)
		start := time.Now()
		if err := play(t.Context(), &c, nil, nil, true, true, video, audio); err != nil {
			t.Fatal(err)
		}
		if time.Since(start) != 4*time.Second || len(c.video) != cap(video) || len(c.packets) != cap(audio) {
			t.Fatalf("elapsed %v, video %d, audio %d", time.Since(start), len(c.video), len(c.packets))
		}
		for i, packet := range c.packets {
			if !bytes.Equal(packet, []byte{byte(i)}) {
				t.Fatalf("audio %d: %x", i, packet)
			}
		}
	})
}
