package main

import "strings"

const (
	stagingClusterEnableEnv  = "ZEROHOME_STAGING_CLI_CLUSTER"
	stagingClusterScratchEnv = stagingClusterEnableEnv + "_SCRATCH"
	stagingClusterNodeEnv    = stagingClusterEnableEnv + "_NODE"
)

func stagingClusterRequested(env []string) bool {
	for _, entry := range env {
		key, _, _ := strings.Cut(entry, "=")
		if key == stagingClusterEnableEnv || strings.HasPrefix(key, stagingClusterEnableEnv+"_") {
			return true
		}
	}
	return false
}
