//go:build onnxruntime

package motion

import (
	"context"
	_ "embed"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
)

//go:embed onnx_worker.py
var onnxWorker string

// ONNXEngine owns one local CPU session. Pass engine.Run to NewYOLODetector
// and defer engine.Close(). Calls are serialized. Cancellation during native
// work kills the worker; the next call opens a fresh session.
type ONNXEngine struct {
	python, model string
	busy          chan struct{}
	closed        bool
	cmd           *exec.Cmd
	in            io.WriteCloser
	out           io.ReadCloser
	buf           []byte
}

// NewONNXEngine requires -tags onnxruntime, absolute paths to a trusted Python
// 3 interpreter with numpy and onnxruntime installed, and a trusted local
// static COCO detection export. The context covers startup, not the lifetime
// of the engine. Supply deadlines for startup and each inference.
func NewONNXEngine(ctx context.Context, python, model string) (*ONNXEngine, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for _, path := range []string{python, model} {
		if !filepath.IsAbs(path) {
			return nil, errors.New("ONNX interpreter and model paths must be absolute")
		}
		info, err := os.Stat(path)
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			return nil, errors.New("ONNX interpreter and model must be regular files")
		}
	}
	e := &ONNXEngine{python: python, model: model, busy: make(chan struct{}, 1)}
	if err := e.exchange(ctx, nil, nil); err != nil {
		return nil, err
	}
	e.buf = make([]byte, 4*3*yoloPlane)
	return e, nil
}

// Close waits for any active call to finish and reaps the worker. Cancel
// the call's context first to interrupt it.
func (e *ONNXEngine) Close() error {
	e.busy <- struct{}{}
	defer func() { <-e.busy }()
	e.closed = true
	e.stop()
	return nil
}

func (e *ONNXEngine) stop() {
	if e.cmd != nil {
		_ = e.cmd.Process.Kill()
		_ = e.cmd.Wait()
		e.cmd = nil
		e.in, e.out = nil, nil
	}
}

func (e *ONNXEngine) start() error {
	cmd := exec.Command(e.python, "-I", "-B", "-u", "-c", onnxWorker, e.model)
	// Inference needs no service credentials, DB configuration or proxy settings.
	cmd.Env = []string{"OPENBLAS_NUM_THREADS=1", "OMP_NUM_THREADS=1", "MKL_NUM_THREADS=1"}
	in, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		in.Close()
		return err
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start ONNX worker: %w", err)
	}
	e.cmd, e.in, e.out = cmd, in, out
	return nil
}

func (e *ONNXEngine) status() error {
	var code [1]byte
	if _, err := io.ReadFull(e.out, code[:]); err != nil {
		return fmt.Errorf("ONNX worker response: %w", err)
	}
	switch code[0] {
	case 'K':
		return nil
	case 'D':
		return errors.New("ONNX worker requires numpy and onnxruntime")
	case 'M':
		return errors.New("cannot load ONNX model with CPUExecutionProvider")
	case 'T':
		return errors.New("expected static float32 ONNX input [1,3,640,640] and output [1,84,8400]")
	case 'R':
		return errors.New("ONNX inference failed")
	default:
		return errors.New("invalid ONNX worker response")
	}
}

// The protocol is a startup status, then fixed-size little-endian float32
// requests and status-prefixed responses. Discard the session on any error:
// after interrupted I/O neither side can rely on frame boundaries.
func (e *ONNXEngine) exchange(ctx context.Context, input, output []byte) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	starting := e.cmd == nil
	if starting {
		if err := e.start(); err != nil {
			return err
		}
	}
	process := e.cmd.Process
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = process.Kill()
		close(done)
	})
	defer func() {
		if !stop() {
			<-done
		}
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		if err != nil {
			e.stop()
		}
	}()
	if starting {
		if err := e.status(); err != nil {
			return err
		}
	}
	if input == nil {
		return nil
	}
	if _, err := e.in.Write(input); err != nil {
		return fmt.Errorf("send ONNX input: %w", err)
	}
	if err := e.status(); err != nil {
		return err
	}
	if _, err := io.ReadFull(e.out, output); err != nil {
		return fmt.Errorf("read ONNX output: %w", err)
	}
	return nil
}

// Run implements YOLOEngine. Returned data is owned by the caller.
func (e *ONNXEngine) Run(ctx context.Context, input []float32) (YOLOOutput, error) {
	select {
	case <-ctx.Done():
		return YOLOOutput{}, ctx.Err()
	case e.busy <- struct{}{}:
		defer func() { <-e.busy }()
	}
	if err := ctx.Err(); err != nil {
		return YOLOOutput{}, err
	}
	if e.closed {
		return YOLOOutput{}, os.ErrClosed
	}
	if len(input) != 3*yoloPlane {
		return YOLOOutput{}, errors.New("expected ONNX input [1,3,640,640]")
	}
	defer clear(e.buf)
	for i, v := range input {
		if !(v >= 0 && v <= 1) {
			return YOLOOutput{}, errors.New("invalid normalized ONNX input")
		}
		binary.LittleEndian.PutUint32(e.buf[i*4:], math.Float32bits(v))
	}
	response := e.buf[:4*84*yoloAnchors]
	if err := e.exchange(ctx, e.buf, response); err != nil {
		return YOLOOutput{}, err
	}
	data := make([]float32, 84*yoloAnchors)
	for i := range data {
		v := math.Float32frombits(binary.LittleEndian.Uint32(response[i*4:]))
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) || (i >= 4*yoloAnchors && (v < 0 || v > 1)) {
			return YOLOOutput{}, errors.New("invalid ONNX output value")
		}
		data[i] = v
	}
	if err := ctx.Err(); err != nil {
		return YOLOOutput{}, err
	}
	return YOLOOutput{Shape: [3]int{1, 84, yoloAnchors}, Data: data}, nil
}
