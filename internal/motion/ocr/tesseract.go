package ocr

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

const (
	tesseractPath = "/usr/bin/tesseract"
	maxTSV        = 64 << 10
	tsvHeader     = "level\tpage_num\tblock_num\tpar_num\tline_num\tword_num\tleft\ttop\twidth\theight\tconf\ttext"
)

var errTesseract = errors.New("ocr: local recognition failed")

// Tesseract opts into the trusted system Tesseract installation and English
// model (Latin letters and digits). Use ocr.Tesseract().ReadPlate as the
// motion callback. Nothing is probed or started until recognition is requested.
func Tesseract() Recognizer {
	return func(ctx context.Context, crop *image.Gray) ([]Candidate, error) {
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, tesseractPath, "stdin", "stdout", "-l", "eng", "--psm", "7",
			"-c", "tessedit_char_whitelist=ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789", "tsv")
		cmd.Dir = "/"
		cmd.Env = []string{"LC_ALL=C", "OMP_THREAD_LIMIT=1"}
		return runTesseract(ctx, cmd, crop)
	}
}

func runTesseract(ctx context.Context, cmd *exec.Cmd, crop *image.Gray) ([]Candidate, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if crop == nil || crop.Rect.Empty() {
		return nil, ErrInvalidCrop
	}
	w, h := crop.Rect.Dx(), crop.Rect.Dy()
	if w <= 0 || h <= 0 || w > maxCropPixels/h || crop.Stride < w || len(crop.Pix) < w || (len(crop.Pix)-w)/crop.Stride < h-1 {
		return nil, ErrInvalidCrop
	}
	// Binary PGM avoids temporary files and excludes padding or adjacent pixels
	// from subimages. Only the header and at most maxCropPixels bytes go in.
	var input bytes.Buffer
	input.Grow(w*h + 32)
	fmt.Fprintf(&input, "P5\n%d %d\n255\n", w, h)
	for y := 0; y < h; y++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		off := y * crop.Stride
		input.Write(crop.Pix[off : off+w])
	}
	out := &tsvOutput{cmd: cmd}
	cmd.Stdin, cmd.Stdout = &input, out
	// nil stderr goes to the null device. Run waits for the direct child and
	// its pipe copies, including after CommandContext kills it on cancellation.
	cmd.WaitDelay = 100 * time.Millisecond
	err := cmd.Run()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil {
		if cmd.Process == nil {
			return nil, ErrUnavailable
		}
		return nil, errTesseract
	}
	return parseTSV(out.buf.String())
}

type tsvOutput struct {
	cmd *exec.Cmd
	buf bytes.Buffer
}

func (o *tsvOutput) Write(p []byte) (int, error) {
	if len(p) > maxTSV-o.buf.Len() {
		_ = o.cmd.Process.Kill()
		return 0, errTesseract
	}
	return o.buf.Write(p)
}

// Tesseract reports word confidence on a 0..100 scale; structural rows
// have -1. Join split plates only within a line and use its weakest word.
func parseTSV(s string) ([]Candidate, error) {
	header, rows, _ := strings.Cut(s, "\n")
	if strings.TrimSuffix(header, "\r") != tsvHeader {
		return nil, errTesseract
	}
	var results []Candidate
	var line [4]string
	for row := range strings.Lines(rows) {
		fields := strings.SplitN(strings.TrimRight(row, "\r\n"), "\t", 12)
		if len(fields) != 12 {
			return nil, errTesseract
		}
		switch fields[0] {
		case "1", "2", "3", "4":
			continue
		case "5":
		default:
			return nil, errTesseract
		}
		conf, err := strconv.ParseFloat(fields[10], 64)
		if err != nil || !(conf >= 0 && conf <= 100) || fields[11] == "" {
			return nil, errTesseract
		}
		key := [4]string(fields[1:5])
		if len(results) == 0 || key != line {
			if len(results) == 128 {
				break
			}
			line = key
			results = append(results, Candidate{Confidence: 1})
		}
		c := &results[len(results)-1]
		if len(c.Text)+len(fields[11]) > 256 {
			return nil, errTesseract
		}
		c.Text += fields[11]
		c.Confidence = min(c.Confidence, conf/100)
	}
	return results, nil
}
