//go:build !linux || !staging_media

package main

import (
	"errors"
	"testing"
)

func TestStagingCLIRefusedWithoutSupportedBuild(t *testing.T) {
	t.Setenv(stagingCLIEnableEnv, "1")
	t.Setenv(stagingCLICameraEnv, "42")
	t.Setenv(stagingCLIScratchEnv, "/tmp/scratch")
	if err := run(); !errors.Is(err, errStagingCLIUnavailable) {
		t.Fatalf("expected tagged build refusal, got %v", err)
	}
}
