//go:build onnxruntime

package motion

import (
	"context"
	"encoding/base64"
	"errors"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func onnxPython(t *testing.T) string {
	t.Helper()
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 unavailable")
	}
	if err := exec.Command(python, "-I", "-B", "-c", "import importlib.util; assert importlib.util.find_spec('numpy')").Run(); err != nil {
		t.Skip("numpy unavailable")
	}
	return python
}

// Exercise the actual embedded worker and transport without requiring ORT.
// This non-parallel test substitutes only the Python runtime module.
func TestONNXWorker(t *testing.T) {
	python := onnxPython(t)
	t.Setenv("ZEROHOME_MYSQL_DSN", "synthetic-not-for-worker")
	worker := onnxWorker
	t.Cleanup(func() { onnxWorker = worker })
	onnxWorker = `
import os, sys, types, time
assert 'ZEROHOME_MYSQL_DSN' not in os.environ
class Session:
    def __init__(self, path, sess_options, providers):
        assert providers == ['CPUExecutionProvider']
        self.path = path
        self.providers = providers
    def disable_fallback(self): pass
    def get_providers(self): return self.providers
    def get_inputs(self):
        return [types.SimpleNamespace(name='x', type='tensor(float)', shape=[1,3,640,640])]
    def get_outputs(self):
        shape = [1,84,'anchors'] if self.path.endswith('dynamic') else [1,84,8400]
        return [types.SimpleNamespace(name='y', type='tensor(float)', shape=shape)]
    def run(self, names, feed):
        x = feed['x']
        assert names == ['y'] and x.shape == (1,3,640,640) and x.dtype == np.float32
        if x.flat[0] == 1:
            open(self.path + '.running', 'xb').close()
            time.sleep(30)
        y = np.zeros((1,84,8400), dtype=np.float32)
        if x.flat[1] == 1: return [y.transpose(0,2,1)]
        if x.flat[2] == 1: return [y.astype(np.float64)]
        if x.flat[3] == 1: y.flat[0] = np.nan
        y[0,4,0] = x.flat[-1]
        return [y]
sys.modules['onnxruntime'] = types.SimpleNamespace(SessionOptions=types.SimpleNamespace, InferenceSession=Session)
` + worker
	// This budget covers several interpreter starts and cold NumPy imports.
	// The cancellation check below uses the worker's own readiness signal.
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	model := filepath.Join(t.TempDir(), "dynamic")
	if err := os.WriteFile(model, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewONNXEngine(ctx, python, model); err == nil || !strings.Contains(err.Error(), "static float32") {
		t.Fatalf("dynamic output: %v", err)
	}
	if err := os.Rename(model, model+".onnx"); err != nil {
		t.Fatal(err)
	}
	e, err := NewONNXEngine(ctx, python, model+".onnx")
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	var run YOLOEngine = e.Run
	if _, err := run(ctx, nil); err == nil {
		t.Fatal("accepted empty input")
	}
	x := make([]float32, 3*yoloPlane)
	for _, v := range []float32{-1, 2, float32(math.NaN())} {
		x[0] = v
		if _, err := run(ctx, x); err == nil {
			t.Fatal("accepted invalid input")
		}
	}
	x[0] = 1
	// Under -race, encoding the input can take longer than a short timeout.
	// Cancel only once the worker has actually entered its inference call.
	short, stop := context.WithCancel(ctx)
	defer stop()
	result := make(chan error, 1)
	go func() {
		_, err := run(short, x)
		result <- err
	}()
	for {
		if _, err := os.Stat(model + ".onnx.running"); err == nil {
			break
		} else if !os.IsNotExist(err) {
			t.Fatal(err)
		}
		select {
		case err := <-result:
			t.Fatalf("worker exited before cancellation: %v", err)
		case <-time.After(5 * time.Millisecond):
		}
	}
	stop()
	if err := <-result; !errors.Is(err, context.Canceled) || e.cmd != nil {
		t.Fatalf("cancel: %v", err)
	}
	x[0] = 0
	for i := 1; i <= 3; i++ {
		x[i] = 1
		if _, err := run(ctx, x); err == nil {
			t.Fatalf("accepted invalid result %d", i)
		}
		x[i] = 0
	}
	for _, v := range []float32{0.25, 0.75} {
		x[len(x)-1] = v
		out, err := run(ctx, x)
		if err != nil || out.Shape != [3]int{1, 84, 8400} || out.Data[4*yoloAnchors] != v {
			t.Fatalf("round trip: %v", err)
		}
	}
	e.Close()
	if _, err := run(ctx, x); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("closed: %v", err)
	}
}

func TestONNXSyntheticModel(t *testing.T) {
	python := onnxPython(t)
	if err := exec.Command(python, "-I", "-B", "-c", "import importlib.util; assert importlib.util.find_spec('onnxruntime')").Run(); err != nil {
		t.Skip("onnxruntime unavailable: actual CPU inference not exercised")
	}
	// Locally constructed ModelProto, IR 8, opset 13: ReduceMax(x, keepdims=0)
	// followed by Expand(max, [1,84,8400]). No weights or external data.
	model, err := base64.StdEncoding.DecodeString("CAg6hgEKIgoBeBIBbSIJUmVkdWNlTWF4Kg8KCGtlZXBkaW1zGACgAQIKEQoBbQoBcxIBeSIGRXhwYW5kEgR0ZXN0Kg4IAxAHOAE4VDjQQUIBc1odCgF4EhgKFggBEhIKAggBCgIIAwoDCIAFCgMIgAViGAoBeRITChEIARINCgIIAQoCCFQKAwjQQUICEA0=")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "max.onnx")
	if err := os.WriteFile(path, model, 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	e, err := NewONNXEngine(ctx, python, path)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	x := make([]float32, 3*yoloPlane)
	x[len(x)-1] = 0.625
	out, err := e.Run(ctx, x)
	if err != nil {
		t.Fatal(err)
	}
	for i, v := range out.Data {
		if v != 0.625 {
			t.Fatalf("output[%d]=%v", i, v)
		}
	}
}
