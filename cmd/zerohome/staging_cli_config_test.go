package main

import (
	"os"
	"strings"
	"testing"
)

func TestStagingCLIRequiresCompleteOptIn(t *testing.T) {
	for _, key := range []string{stagingCLIEnableEnv, stagingCLICameraEnv, stagingCLIScratchEnv} {
		t.Setenv(key, "") // Restore the original environment after the test.
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name string
		env  map[string]string
	}{
		{name: "ordinary"},
		{"empty activation", map[string]string{stagingCLIEnableEnv: ""}},
		{"empty camera", map[string]string{stagingCLICameraEnv: ""}},
		{"empty scratch", map[string]string{stagingCLIScratchEnv: ""}},
		{"all empty", map[string]string{stagingCLIEnableEnv: "", stagingCLICameraEnv: "", stagingCLIScratchEnv: ""}},
		{"no camera", map[string]string{stagingCLIEnableEnv: "1", stagingCLIScratchEnv: "/tmp/scratch"}},
		{"no scratch", map[string]string{stagingCLIEnableEnv: "1", stagingCLICameraEnv: "1"}},
		{"no activation", map[string]string{stagingCLICameraEnv: "1", stagingCLIScratchEnv: "/tmp/scratch"}},
		{"invalid opt-in", map[string]string{stagingCLIEnableEnv: "true", stagingCLICameraEnv: "1", stagingCLIScratchEnv: "/tmp/scratch"}},
		{"activation with empty fields", map[string]string{stagingCLIEnableEnv: "1", stagingCLICameraEnv: "", stagingCLIScratchEnv: ""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for key, value := range tc.env {
				t.Setenv(key, value)
			}
			cfg, err := loadStagingCLIConfig("", "", "")
			if cfg != nil || (err != nil) != (len(tc.env) > 0) || (err != nil && !strings.Contains(err.Error(), "explicit activation")) {
				t.Fatalf("got config=%+v, err=%v", cfg, err)
			}
		})
	}
}
