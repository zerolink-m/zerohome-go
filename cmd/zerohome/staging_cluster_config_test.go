package main

import "testing"

func TestStagingClusterRequested(t *testing.T) {
	for _, tc := range []struct {
		entry string
		want  bool
	}{
		{"ZEROHOME_STAGING_CLI_MEDIA=1", false},
		{"ZEROHOME_STAGING_CLI_CLUSTERED=1", false},
		{"ZEROHOME_STAGING_CLI_CLUSTER=", true},
		{"ZEROHOME_STAGING_CLI_CLUSTER_NODE=", true},
		{"ZEROHOME_STAGING_CLI_CLUSTER_NDOE=", true},
	} {
		if got := stagingClusterRequested([]string{"HOST=127.0.0.1", tc.entry}); got != tc.want {
			t.Errorf("request %q = %t, want %t", tc.entry, got, tc.want)
		}
	}
	if stagingClusterRequested(nil) {
		t.Fatal("an absent activation must not dispatch cluster mode")
	}
}
