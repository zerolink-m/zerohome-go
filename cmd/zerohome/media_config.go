package main

import (
	"errors"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/go-sql-driver/mysql"
)

// isolated-v1 is an operator assertion, not a sandbox. Only a trusted
// supervisor with a private anonymous pipe and an independently confined,
// single-source worker may enable it. Never take worker settings from HTTP.
func mediaWorkerCamera(env []string) (int64, error) {
	var mode, camera, dsn string
	var requested, incompatible bool
	for _, entry := range env {
		key, value, _ := strings.Cut(entry, "=")
		switch key {
		case "ZEROHOME_MEDIA_WORKER":
			mode = value
			requested = true
		case "ZEROHOME_MEDIA_CAMERA_ID":
			camera = value
			requested = true
		case "ZEROHOME_MYSQL_DSN":
			dsn = value
		case "HOST":
			incompatible = incompatible || value != "" && value != "127.0.0.1"
		case "PORT":
			if value != "" {
				_, err := strconv.ParseUint(value, 10, 16)
				incompatible = incompatible || err != nil
			}
		case "ZEROHOME_ALLOW_QUIESCENT_CAMERA_DELETE", "ZEROHOME_ALLOW_QUIESCENT_USER_DELETE", switchDeleteEnv, connectionDeleteEnv, motionEventDeleteEnv, cameraMotionControlEnv,
			"ZEROHOME_ENABLE_SESSION_CLEANUP", notifyCleanupEnv, "ZEROHOME_TRUST_PROXY_REAL_IP", "ZEROHOME_ENABLE_ICE_CONFIG":
			incompatible = incompatible || value != "" && value != "0"
		case recordingRootEnv, motionRootEnv:
			incompatible = incompatible || value != ""
		default:
			if strings.HasPrefix(key, "ZEROHOME_MEDIA_") {
				return 0, errors.New("unsupported media worker setting")
			}
			incompatible = incompatible || strings.HasPrefix(key, "ZEROHOME_STAGING_")
		}
	}
	if !requested {
		return 0, nil
	}
	id, err := strconv.ParseInt(camera, 10, 64)
	if mode != "isolated-v1" || err != nil || id <= 0 || strconv.FormatInt(id, 10) != camera {
		return 0, errors.New("media requires ZEROHOME_MEDIA_WORKER=isolated-v1 and a positive decimal ZEROHOME_MEDIA_CAMERA_ID")
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil || cfg.Net != "unix" || !filepath.IsAbs(cfg.Addr) || cfg.DBName == "" {
		return 0, errors.New("media worker requires a Unix socket ZEROHOME_MYSQL_DSN with a database")
	}
	if incompatible || motionS3Configured(env) {
		return 0, errors.New("media worker requires loopback, numeric port and no staging or conflicting opt-ins")
	}
	return id, nil
}
