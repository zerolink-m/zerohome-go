package main

import (
	"context"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"testing"
	"time"
)

var workerEnv = []string{"ZEROHOME_MEDIA_WORKER=isolated-v1", "ZEROHOME_MEDIA_CAMERA_ID=42", "ZEROHOME_MYSQL_DSN=test:never-echo@unix(/nonexistent/mysql.sock)/test"}

func TestMediaWorkerConfig(t *testing.T) {
	if cfg, err := mediaWorkerConfig([]string{"HOST=0.0.0.0", stagingCLIEnableEnv + "=1"}); err != nil || cfg != nil {
		t.Fatal("ordinary configuration changed")
	}
	if cfg, err := mediaWorkerConfig(workerEnv); err != nil || cfg == nil || cfg.single != 42 {
		t.Fatal("worker configuration rejected")
	}
	for _, entry := range []string{"ZEROHOME_MEDIA_URL=rtsp://never-echo", "ZEROHOME_MEDIA_FFMPEG=never-echo", "HOST=0.0.0.0", "PORT=http", stagingCLIScratchEnv + "=", stagingClusterEnableEnv + "=1", stagingCLIEnableEnv + "=1", motionS3Prefix + "BUCKET=x", motionRootEnv + "=/tmp", recordingRootEnv + "=/tmp", "ZEROHOME_ALLOW_QUIESCENT_CAMERA_DELETE=1", connectionDeleteEnv + "=1", motionEventDeleteEnv + "=1", cameraMotionControlEnv + "=1", "ZEROHOME_ENABLE_SESSION_CLEANUP=1", notifyCleanupEnv + "=1", "ZEROHOME_TRUST_PROXY_REAL_IP=1"} {
		if _, err := mediaWorkerConfig(append(workerEnv, entry)); err == nil || strings.Contains(err.Error(), "never-echo") {
			t.Fatalf("unsafe config handling for %s", strings.Split(entry, "=")[0])
		}
	}
	for _, env := range [][]string{workerEnv[1:], workerEnv[:2], {workerEnv[0], workerEnv[2]}, {workerEnv[0], workerEnv[1], "ZEROHOME_MYSQL_DSN=test@tcp(example.invalid:3306)/test"}} {
		if _, err := mediaWorkerConfig(env); err == nil {
			t.Fatal("accepted incomplete or remote configuration")
		}
	}
	for _, id := range []string{"", "0", "-1", "+42", "042", " 42", "9223372036854775808"} {
		if _, err := mediaWorkerConfig([]string{workerEnv[0], "ZEROHOME_MEDIA_CAMERA_ID=" + id, workerEnv[2]}); err == nil {
			t.Fatal("accepted invalid ID")
		}
	}
}

func TestMediaWorkerStartup(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux fd adoption")
	}
	if os.Getenv("ZH_TEST_WORKER_STARTUP") == "1" {
		if err := run(); err == nil || err.Error() != "CLI media did not become ready" {
			t.Fatalf("expected refusal before database startup, got %v", err)
		}
		return
	}
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, err := w.Write([]byte("ZHMEDIA1")); err != nil {
		t.Fatal(err)
	}
	w.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMediaWorkerStartup$")
	cmd.Env = append(workerEnv, "ZH_TEST_WORKER_STARTUP=1")
	cmd.ExtraFiles = []*os.File{r}
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("startup: %v %s", err, output)
	}
}
