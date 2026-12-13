//go:build !linux || !staging_cluster

package main

import "errors"

func runStagingCluster(_ []string) error {
	return errors.New("CLI cluster staging requires Linux and a staging_cluster build")
}
