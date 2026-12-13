//go:build linux && staging_media

package httpapi

import (
	"context"
	"errors"
	"github.com/zerolink-m/zerohome-go/internal/media/stagingpipe"
	"net/http"
)

// StartCLIMediaPipe adopts the supervisor's fixed read descriptor and starts
// validation. Call once, before initializing the database or network poller.
// This checks descriptor shape, not whether the launcher ran its preflight.
func StartCLIMediaPipe(ctx context.Context, cameraID int64) (*CLIMediaPipe, error) {
	if cameraID <= 0 {
		return nil, errors.New("CLI media requires a positive fixture camera ID")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	pipe, err := adoptCLIMediaPipe()
	if err != nil {
		return nil, err
	}
	return receiveCLIMediaPipe(ctx, cameraID, pipe, stagingpipe.ReceiveOptions{}), nil
}

// NewWithAccountsAndCLIMediaPipe binds a single read-only pipe generation to
// the existing media handlers without changing ordinary CLI routing. Wait for
// runtime readiness before opening the HTTP listener.
func NewWithAccountsAndCLIMediaPipe(version string, repo SessionRepository, config AuthConfig, media MediaConfig, runtime *CLIMediaPipe) (http.Handler, error) {
	return newWithAccountsAndCLIMediaPipe(version, repo, config, media, runtime)
}
