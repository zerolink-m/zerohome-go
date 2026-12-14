package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestConfigureWithoutDatabase(t *testing.T) {
	h, closeDB, err := configure("", "")
	if err != nil {
		t.Fatal(err)
	}
	defer closeDB()
	r := httptest.NewRequest(http.MethodGet, "/v1/users/4/sessions", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusNotFound {
		t.Fatalf("session route must be opt-in, got %d", w.Code)
	}
}

func TestCameraMotionControlRequiresDatabase(t *testing.T) {
	checkOptInRequiresDatabase(t, cameraMotionControlEnv)
}

func TestCameraMotionControlRejectsStaging(t *testing.T) {
	t.Setenv(cameraMotionControlEnv, "1")
	for _, key := range []string{stagingClusterEnableEnv, stagingCLIEnableEnv} {
		t.Run(key, func(t *testing.T) {
			t.Setenv(key, "1")
			if err := run(); err == nil || !strings.Contains(err.Error(), "staging disallows camera motion control") {
				t.Fatalf("expected early configuration rejection, got %v", err)
			}
		})
	}
}

func TestConfigureMotionEventDeleteRequiresDatabase(t *testing.T) {
	checkOptInRequiresDatabase(t, motionEventDeleteEnv)
}

func TestConfigureSwitchDeleteRequiresDatabase(t *testing.T) {
	checkOptInRequiresDatabase(t, switchDeleteEnv)
}

func TestConfigureConnectionDeleteRequiresDatabase(t *testing.T) {
	checkOptInRequiresDatabase(t, connectionDeleteEnv)
}

func checkOptInRequiresDatabase(t *testing.T, key string) {
	t.Helper()
	for _, k := range []string{switchDeleteEnv, connectionDeleteEnv, motionEventDeleteEnv, cameraMotionControlEnv} {
		t.Setenv(k, "")
	}
	t.Setenv("ZEROHOME_ALLOW_QUIESCENT_CAMERA_DELETE", "")
	t.Setenv("ZEROHOME_ALLOW_QUIESCENT_USER_DELETE", "")
	t.Setenv(recordingRootEnv, "")
	for _, flag := range []string{"", "true", "1"} {
		t.Setenv(key, flag)
		_, closeDB, err := configure("", "")
		if closeDB != nil {
			closeDB()
		}
		if flag == "1" {
			if err == nil || !strings.Contains(err.Error(), "requires ZEROHOME_MYSQL_DSN") {
				t.Fatalf("expected a DB requirement for explicit opt-in, got %v", err)
			}
		} else if err != nil {
			t.Fatalf("%s=%q should leave feature disabled: %v", key, flag, err)
		}
	}
}

func TestBoundedTimeout(t *testing.T) {
	for _, tc := range []struct{ input, want time.Duration }{
		{0, 5 * time.Second}, {-time.Second, 5 * time.Second},
		{time.Second, time.Second}, {15 * time.Second, 5 * time.Second},
	} {
		if got := boundedTimeout(tc.input, 5*time.Second); got != tc.want {
			t.Errorf("boundedTimeout(%s) = %s, want %s", tc.input, got, tc.want)
		}
	}
}

func TestInvalidDSNDoesNotLeakInput(t *testing.T) {
	const secret = "not-to-be-logged"
	for _, dsn := range []string{"test:" + secret + "@tcp(127.0.0.1:3306)/", secret + "-malformed"} {
		_, _, err := configure("", dsn)
		if err == nil || strings.Contains(err.Error(), secret) {
			t.Fatal("expected sanitized configuration error")
		}
	}
}
