//go:build !linux || !staging_cluster

package main

import (
	"strings"
	"testing"
)

func TestStagingClusterUnsupportedDispatch(t *testing.T) {
	for _, key := range []string{stagingClusterEnableEnv, stagingClusterNodeEnv, stagingClusterEnableEnv + "_TYPO"} {
		t.Run(key, func(t *testing.T) {
			t.Setenv(key, "")
			if err := run(); err == nil || !strings.Contains(err.Error(), "requires Linux and a staging_cluster build") {
				t.Fatalf("expected early unsupported-build failure, got %v", err)
			}
		})
	}
}
