package ocr

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

const wordRow = "5\t1\t1\t1\t1\t1\t10\t20\t30\t40\t"

func TestTesseractConfidence(t *testing.T) {
	prefix := tsvHeader + "\n4\t1\t1\t1\t1\t0\t10\t20\t30\t40\t-1\t\n"
	if got, err := parseTSV(prefix); err != nil || len(got) != 0 {
		t.Fatal("structural rows should be a miss")
	}
	rows := prefix + wordRow + "99.5\tA123BC\n" +
		"5\t1\t1\t1\t1\t2\t10\t20\t30\t40\t49.99\t77\n" +
		"5\t1\t1\t1\t2\t1\t10\t20\t30\t40\t50\tB123CC77\n"
	got, err := parseTSV(rows)
	if err != nil || len(got) != 2 || got[0].Text != "A123BC77" || got[0].Confidence >= .5 || firstPlate(got) != "B123CC 77" {
		t.Fatalf("split lines: %+v, %v", got, err)
	}
	for _, bad := range []string{"-1", "101", "NaN", "Inf", "secret"} {
		if _, err := parseTSV(prefix + wordRow + bad + "\tA123BC77\n"); err != errTesseract {
			t.Errorf("unexpected error: %v", err)
		}
	}
}

// Stand-in subprocess exercises the real pipe and wait paths, not recognition.
func TestTesseractStandIn(t *testing.T) {
	mode := os.Getenv("OCR_TEST_CHILD")
	if mode == "" {
		return
	}
	switch mode {
	case "blocked":
		time.Sleep(10 * time.Second)
	case "overflow":
		fmt.Print(strings.Repeat("x", maxTSV+1))
		time.Sleep(10 * time.Second)
	case "failure":
		fmt.Fprint(os.Stderr, "secret diagnostic")
		os.Exit(1)
	case "bad":
		fmt.Print("secret malformed response")
	case "pgm":
		data, err := io.ReadAll(os.Stdin)
		if err != nil || string(data) != "P5\n2 2\n255\n\x00\xff\xff\x00" {
			os.Exit(2)
		}
		fmt.Println(tsvHeader)
		fmt.Println(wordRow + "87.5\tA123BC77")
	}
	os.Exit(0)
}

func TestTesseractProcess(t *testing.T) {
	for _, mode := range []string{"pgm", "failure", "bad", "overflow", "blocked"} {
		t.Run(mode, func(t *testing.T) {
			limit := 2 * time.Second
			crop := &image.Gray{Pix: []byte{0, 255, 42, 255, 0}, Stride: 3, Rect: image.Rect(2, 3, 4, 5)}
			want := errTesseract
			switch mode {
			case "pgm":
				want = nil
			case "blocked":
				limit = 200 * time.Millisecond
				crop = image.NewGray(image.Rect(0, 0, 2048, 2048))
				want = context.DeadlineExceeded
			}
			ctx, cancel := context.WithTimeout(t.Context(), limit)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestTesseractStandIn$")
			cmd.Env = []string{"OCR_TEST_CHILD=" + mode, "GORACE=atexit_sleep_ms=0"}
			got, err := runTesseract(ctx, cmd, crop)
			if err != want || cmd.ProcessState == nil || (err != nil && len(got) != 0) {
				t.Fatalf("got %v, state %v", err, cmd.ProcessState)
			}
			if mode == "pgm" && (len(got) != 1 || got[0].Confidence != .875 || firstPlate(got) != "A123BC 77") {
				t.Fatal("unexpected stand-in result")
			}
		})
	}
}

func TestTesseractGuards(t *testing.T) {
	recognize := Tesseract()
	for _, crop := range []*image.Gray{nil, {}, {Rect: image.Rect(0, 0, 2, 2), Stride: 2, Pix: []byte{0, 0}}, {Rect: image.Rect(0, 0, maxCropPixels+1, 1)}} {
		if _, err := recognize(t.Context(), crop); err != ErrInvalidCrop {
			t.Fatalf("invalid crop: %v", err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	crop := image.NewGray(image.Rect(0, 0, 1, 1))
	if _, err := recognize(ctx, crop); err != context.Canceled {
		t.Fatalf("canceled: %v", err)
	}
	cmd := exec.CommandContext(t.Context(), "/nonexistent/secret-path")
	if _, err := runTesseract(t.Context(), cmd, crop); err != ErrUnavailable {
		t.Fatalf("missing binary: %v", err)
	}
}

func TestTesseractSynthetic(t *testing.T) {
	const font = "/usr/share/fonts/truetype/dejavu/DejaVuSansMono-Bold.ttf"
	for _, path := range []string{"/usr/bin/ffmpeg", font} {
		if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
			t.Skipf("synthetic integration requires %s", path)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	filter := "color=white:s=480x120,drawtext=fontfile=" + font + ":text=A123BC77:fontsize=80:fontcolor=black:x=(w-text_w)/2:y=(h-text_h)/2"
	cmd := exec.CommandContext(ctx, "/usr/bin/ffmpeg", "-v", "error", "-threads", "1", "-f", "lavfi", "-i", filter, "-frames:v", "1", "-threads", "1", "-pix_fmt", "gray", "-f", "rawvideo", "pipe:1")
	cmd.Env = []string{"LC_ALL=C"}
	pixels, err := cmd.Output()
	if err != nil || len(pixels) != 480*120 || !bytes.Contains(pixels, []byte{0}) {
		t.Fatalf("synthetic render failed: %v", err)
	}
	crop := image.NewGray(image.Rect(0, 0, 480, 120))
	for i, p := range pixels {
		if p >= 128 {
			crop.Pix[i] = 255
		}
	}
	got, err := Tesseract()(ctx, crop)
	if _, statErr := os.Stat(tesseractPath); errors.Is(statErr, os.ErrNotExist) {
		if err != ErrUnavailable || len(got) != 0 {
			t.Fatalf("missing system engine: %v", err)
		}
		t.Skip("synthetic crop generated; verified unavailable path only, /usr/bin/tesseract absent")
	}
	if err != nil || firstPlate(got) != "A123BC 77" {
		t.Fatalf("synthetic recognition: %+v, %v", got, err)
	}
}
