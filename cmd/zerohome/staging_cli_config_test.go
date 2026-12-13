package main

import (
	"strings"
	"testing"
)

func TestStagingCLIRequiresCompleteOptIn(t *testing.T) {
	for _, tc := range []struct {
		name, enable, camera, scratch string
		wantErr                       bool
	}{
		{name: "ordinary"},
		{name: "no camera", enable: "1", scratch: "/tmp/scratch", wantErr: true},
		{name: "no scratch", enable: "1", camera: "1", wantErr: true},
		{name: "no activation", camera: "1", scratch: "/tmp/scratch", wantErr: true},
		{name: "invalid opt-in", enable: "true", camera: "1", scratch: "/tmp/scratch", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(stagingCLIEnableEnv, tc.enable)
			t.Setenv(stagingCLICameraEnv, tc.camera)
			t.Setenv(stagingCLIScratchEnv, tc.scratch)
			cfg, err := loadStagingCLIConfig("", "", "")
			if cfg != nil || (err != nil) != tc.wantErr || (err != nil && !strings.Contains(err.Error(), "explicit activation")) {
				t.Fatalf("got config=%+v, err=%v", cfg, err)
			}
		})
	}
}
