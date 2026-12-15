package main

import (
	"errors"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/go-sql-driver/mysql"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type workerConfig struct {
	single  int64
	cameras []store.StandaloneCamera
}

// Both modes require a trusted supervisor and a separate, confined worker
// per pipe. Neither the mode nor the source digest establishes isolation.
func mediaWorkerConfig(env []string) (*workerConfig, error) {
	var mode, camera, raw, dsn string
	var hasList, unsupported bool
	var requested, incompatible bool
	for _, entry := range env {
		key, value, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(key, "ZEROHOME_") {
			switch key {
			case "ZEROHOME_MEDIA_WORKER", "ZEROHOME_MEDIA_ALLOWLIST", "ZEROHOME_MYSQL_DSN", "ZEROHOME_APP_VERSION", "ZEROHOME_LEGACY_SESSION_SECRET", "ZEROHOME_LEGACY_SESSION_ALGORITHM":
			default:
				unsupported = true
			}
		}
		switch key {
		case "ZEROHOME_MEDIA_ALLOWLIST":
			raw, hasList, requested = value, true, true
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
				return nil, errors.New("unsupported media worker setting")
			}
			incompatible = incompatible || strings.HasPrefix(key, "ZEROHOME_STAGING_")
		}
	}
	if !requested {
		return nil, nil
	}
	result := new(workerConfig)
	if mode == "isolated-multi-v1" {
		if unsupported || !hasList {
			return nil, errors.New("multi-camera media requires only an operator allowlist and ordinary database settings")
		}
		list, err := store.ParseStandaloneAllowlist(raw)
		if err != nil {
			return nil, err
		}
		result.cameras = list
	} else {
		id, err := strconv.ParseInt(camera, 10, 64)
		if hasList || mode != "isolated-v1" || err != nil || id <= 0 || strconv.FormatInt(id, 10) != camera {
			return nil, errors.New("media requires ZEROHOME_MEDIA_WORKER=isolated-v1 and a positive decimal ZEROHOME_MEDIA_CAMERA_ID")
		}
		result.single = id
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil || cfg.Net != "unix" || !filepath.IsAbs(cfg.Addr) || cfg.DBName == "" {
		return nil, errors.New("media worker requires a Unix socket ZEROHOME_MYSQL_DSN with a database")
	}
	if incompatible || motionS3Configured(env) {
		return nil, errors.New("media worker requires loopback, numeric port and no staging or conflicting opt-ins")
	}
	return result, nil
}
