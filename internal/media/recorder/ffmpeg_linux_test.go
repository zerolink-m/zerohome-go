package recorder

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/recording"
)

func TestFFmpegRecording(t *testing.T) {
	if os.Getenv("ZEROHOME_TEST_FFMPEG") != "1" {
		t.Skip("set ZEROHOME_TEST_FFMPEG=1 to test with FFmpeg and ffprobe")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	root, dir := scratch(t)
	run := func(t *testing.T, name string, args ...string) []byte {
		t.Helper()
		cmd := exec.CommandContext(ctx, name, args...)
		cmd.Env = []string{"LC_ALL=C"}
		cmd.WaitDelay = time.Second
		b, err := cmd.Output()
		if err != nil {
			var exit *exec.ExitError
			if errors.As(err, &exit) {
				t.Fatalf("%s: %v\n%s", name, err, exit.Stderr)
			}
			t.Fatalf("%s: %v", name, err)
		}
		return b
	}

	for _, audio := range []bool{true, false} {
		name := "video-only"
		if audio {
			name = "video-and-audio"
		}
		t.Run(name, func(t *testing.T) {
			args := []string{"-nostdin", "-v", "error", "-filter_threads", "1",
				"-f", "lavfi", "-i", "testsrc2=size=128x72:rate=10"}
			want := []string{"h264:video"}
			if audio {
				args = append(args, "-f", "lavfi", "-i", "sine=frequency=880:sample_rate=48000", "-c:a", "aac")
				want = append(want, "aac:audio")
			}
			args = append(args, "-t", "2", "-c:v", "libx264", "-threads:v", "1", "-g", "10",
				"-movflags", "frag_keyframe+empty_moov+default_base_moof", "-f", "mp4", "pipe:1")
			media := run(t, "ffmpeg", args...)
			// Prove the same finite clip can be supplied as init + fragments
			// from one Go ingest generation, without a camera or a socket.
			hub := ingest.New(0, 0)
			generation := hub.Reset(nil)
			sub, ok := hub.SubscribeGeneration(generation)
			if !ok {
				t.Fatal("could not subscribe to synthetic generation")
			}
			defer sub.Close()
			for off := 0; off < len(media); off += 4096 {
				if err := hub.Feed(generation, media[off:min(len(media), off+4096)]); err != nil {
					t.Fatal(err)
				}
			}
			hub.Reset(nil)
			var clip []byte
			for {
				chunk, err := sub.Next(ctx)
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				clip = append(clip, chunk...)
			}
			if !slices.Equal(clip, media) {
				t.Fatal("ingest did not deliver the complete fixture")
			}
			id, err := Record(ctx, root, 42, clip)
			if err != nil {
				t.Fatal(err)
			}
			if !recording.ValidID(id) {
				t.Fatalf("invalid recording ID %q", id)
			}
			metadata, err := recording.Read(ctx, root, dir, id)
			if err != nil || metadata.ID != id || metadata.Format != "mp4" || metadata.SizeBytes <= 0 {
				t.Fatalf("metadata = %+v, %v", metadata, err)
			}
			file, err := recording.OpenFile(ctx, root, dir, id)
			if err != nil {
				t.Fatal(err)
			}
			file.File.Close()
			path := filepath.Join(dir, id)
			probe := run(t, "ffprobe", "-v", "error", "-protocol_whitelist", "file", "-f", "mov", "-count_frames",
				"-show_entries", "stream=codec_name,codec_type,nb_read_frames", "-of", "json", path)
			var result struct {
				Streams []struct {
					Codec  string `json:"codec_name"`
					Type   string `json:"codec_type"`
					Frames string `json:"nb_read_frames"`
				}
			}
			if err := json.Unmarshal(probe, &result); err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, stream := range result.Streams {
				if stream.Frames == "" || stream.Frames == "0" || stream.Frames == "N/A" ||
					stream.Type == "video" && stream.Frames != "20" {
					t.Fatalf("unexpected frame count: %s", probe)
				}
				got = append(got, stream.Codec+":"+stream.Type)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("streams = %v; want %v", got, want)
			}
			run(t, "ffmpeg", "-nostdin", "-v", "error", "-xerror", "-abort_on", "empty_output_stream",
				"-protocol_whitelist", "file", "-f", "mov", "-i", path, "-map", "0:v:0", "-map", "0:a:0?", "-f", "null", "-")
		})
	}
	if id, err := Record(ctx, root, 42, framingFixture()); id != "" || !errors.Is(err, ErrProcess) {
		t.Fatalf("Record malformed media = %q, %v", id, err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 2 {
		t.Fatalf("destination entries = %v, %v; want two completed recordings", entries, err)
	}
}
