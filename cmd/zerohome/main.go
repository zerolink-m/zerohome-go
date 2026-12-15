package main

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/zerolink-m/zerohome-go/internal/httpapi"
	"github.com/zerolink-m/zerohome-go/internal/notify"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const supportedRevision = "49100_device_activity"
const connectionDeleteEnv = "ZEROHOME_ALLOW_QUIESCENT_CONNECTION_DELETE"
const cameraMotionControlEnv = "ZEROHOME_ENABLE_CAMERA_MOTION_CONTROL"
const motionEventDeleteEnv = "ZEROHOME_ALLOW_QUIESCENT_MOTION_EVENT_DELETE"
const switchDeleteEnv = "ZEROHOME_ALLOW_QUIESCENT_SWITCH_DELETE"

func configure(version, dsn string) (http.Handler, func(), error) {
	h, _, _, closeService, err := configureService(context.Background(), version, dsn, nil, nil)
	return h, closeService, err
}

func configureService(parent context.Context, version, dsn string, staging *stagingCLIConfig, pipe stagingCLIRuntime) (http.Handler, *sql.DB, notify.ScopedPhotoReader, func(), error) {
	return configureWithTuyaTransport(parent, version, dsn, staging, pipe, newTuyaTransport)
}

func configureWithTuyaTransport(parent context.Context, version, dsn string, staging *stagingCLIConfig, pipe stagingCLIRuntime, transport func() tuyaTransport) (http.Handler, *sql.DB, notify.ScopedPhotoReader, func(), error) {
	enabled, err := tuyaSyncRequested(os.Environ(), dsn, staging != nil || pipe != nil)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	media, err := loadRecordingConfig(os.Getenv(recordingRootEnv))
	if err != nil {
		return nil, nil, nil, nil, err
	}
	closeMotion, err := configureMotion(&media, dsn, staging != nil || pipe != nil)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	var cloud tuyaTransport
	if enabled {
		cloud = transport()
	}
	h, db, err := configureDatabase(parent, version, dsn, staging, pipe, media, cloud)
	closeService := func() {
		cloud.closeIdleConnections()
		closeMotion()
		if db != nil {
			_ = db.Close()
		}
	}
	if err != nil {
		closeService()
		return nil, nil, nil, nil, err
	}
	return h, db, media.MotionPhotoStore, closeService, nil
}

func configureDatabase(parent context.Context, version, dsn string, staging *stagingCLIConfig, pipe stagingCLIRuntime, media httpapi.MediaConfig, cloud tuyaTransport) (http.Handler, *sql.DB, error) {
	media.EnableCameraMotionControl = os.Getenv(cameraMotionControlEnv) == "1"
	if media.EnableCameraMotionControl {
		if staging != nil || pipe != nil {
			return nil, nil, errors.New("camera motion control requires ordinary mode")
		}
		if dsn == "" {
			return nil, nil, errors.New("camera motion control requires ZEROHOME_MYSQL_DSN")
		}
	}
	media.AllowQuiescentCameraDelete = os.Getenv("ZEROHOME_ALLOW_QUIESCENT_CAMERA_DELETE") == "1"
	media.AllowQuiescentUserDelete = os.Getenv("ZEROHOME_ALLOW_QUIESCENT_USER_DELETE") == "1"
	media.AllowQuiescentConnectionDelete = os.Getenv(connectionDeleteEnv) == "1"
	media.AllowQuiescentSwitchDelete = os.Getenv(switchDeleteEnv) == "1"
	media.AllowQuiescentMotionEventDelete = os.Getenv(motionEventDeleteEnv) == "1"
	if media.AllowQuiescentMotionEventDelete && (staging != nil || pipe != nil) {
		return nil, nil, errors.New("motion event deletion requires ordinary mode")
	}
	if dsn == "" {
		if media.AllowQuiescentCameraDelete || media.AllowQuiescentUserDelete || media.AllowQuiescentSwitchDelete || media.AllowQuiescentConnectionDelete || media.AllowQuiescentMotionEventDelete {
			return nil, nil, errors.New("quiescent deletion requires ZEROHOME_MYSQL_DSN")
		}
		if media.RecordingRoot != "" {
			return nil, nil, errors.New("recording delivery requires ZEROHOME_MYSQL_DSN")
		}
		handler, err := httpapi.New(version)
		return handler, nil, err
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil || cfg.DBName == "" {
		return nil, nil, errors.New("invalid ZEROHOME_MYSQL_DSN: a database name is required")
	}
	cfg.Timeout = boundedTimeout(cfg.Timeout, 5*time.Second)
	cfg.ReadTimeout = boundedTimeout(cfg.ReadTimeout, 15*time.Second)
	cfg.WriteTimeout = boundedTimeout(cfg.WriteTimeout, 15*time.Second)
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		return nil, nil, errors.New("invalid ZEROHOME_MYSQL_DSN options")
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(4)
	db.SetConnMaxLifetime(5 * time.Minute)
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	if staging != nil {
		var socketOnly bool
		var socket, dataDir string
		if err := db.QueryRowContext(ctx, `SELECT @@global.skip_networking, @@global.socket, @@global.datadir`).Scan(&socketOnly, &socket, &dataDir); err != nil ||
			!socketOnly || socket != staging.socket || dataDir != staging.dataDir+"/" {
			_ = db.Close()
			return nil, nil, errors.New("CLI media staging requires a socket-only MySQL instance using the scratch data directory")
		}
	}
	var revision string
	if err := db.QueryRowContext(ctx, `SELECT IF(COUNT(*) = 1, MIN(version_num), '') FROM alembic_version`).Scan(&revision); err != nil || revision != supportedRevision {
		db.Close()
		return nil, nil, errors.New("MySQL is unavailable or does not have the expected Alembic revision " + supportedRevision)
	}
	config, err := legacyConfig(ctx, db, os.Getenv("ZEROHOME_LEGACY_SESSION_SECRET"), os.Getenv("ZEROHOME_LEGACY_SESSION_ALGORITHM"))
	if err != nil {
		db.Close()
		return nil, nil, err
	}
	config.TrustProxyRealIP = os.Getenv("ZEROHOME_TRUST_PROXY_REAL_IP") == "1"
	if os.Getenv("ZEROHOME_ENABLE_ICE_CONFIG") == "1" {
		config.WebRTCICE, err = loadICEConfig(ctx, db)
		if err != nil {
			db.Close()
			return nil, nil, err
		}
		config.WebRTCICEEnabled = true
	}
	repo := store.Store{DB: db, RecordingRoot: media.RecordingRoot}
	var handler http.Handler
	if pipe != nil {
		handler, err = pipe.newHandler(ctx, version, repo, config, media)
	} else {
		handler, err = httpapi.NewWithAccountsAndMedia(version, ordinaryRepository(repo, cloud), config, media)
	}
	if err != nil {
		db.Close()
		return nil, nil, err
	}
	return handler, db, nil
}

func legacyConfig(ctx context.Context, db *sql.DB, secret, algorithm string) (httpapi.AuthConfig, error) {
	cfg := httpapi.AuthConfig{LegacySessionSecret: secret, LegacyAlgorithm: algorithm}
	rows, err := db.QueryContext(ctx, "SELECT `key`, JSON_UNQUOTE(value), JSON_TYPE(value) FROM global_settings WHERE `key` IN ('JWT_SECRET_SESSION','JWT_SECRET_SHARE','JWT_ALGORITHM','SHARE_TOKEN_MIN_TTL_SECONDS','SHARE_TOKEN_MAX_TTL_SECONDS')")
	if err != nil {
		return cfg, errors.New("could not read legacy session configuration")
	}
	defer rows.Close()
	for rows.Next() {
		var key, value, kind string
		if err := rows.Scan(&key, &value, &kind); err != nil {
			return cfg, errors.New("could not read legacy session configuration")
		}
		switch {
		case key == "JWT_SECRET_SESSION" && secret == "" && kind == "STRING":
			cfg.LegacySessionSecret = value
		case key == "JWT_SECRET_SHARE" && kind == "STRING":
			cfg.ShareSecret = value
		case key == "JWT_ALGORITHM" && algorithm == "" && kind == "STRING":
			cfg.LegacyAlgorithm = value
		case key == "SHARE_TOKEN_MIN_TTL_SECONDS" || key == "SHARE_TOKEN_MAX_TTL_SECONDS":
			ttl, err := strconv.ParseInt(value, 10, 64)
			if err != nil || ttl <= 0 {
				return cfg, errors.New("invalid share token TTL setting")
			}
			if key == "SHARE_TOKEN_MIN_TTL_SECONDS" {
				cfg.ShareMinTTL = ttl
			} else {
				cfg.ShareMaxTTL = ttl
			}
		}
	}
	if rows.Err() != nil {
		return cfg, errors.New("could not read legacy session configuration")
	}
	return cfg, nil
}

func loadICEConfig(ctx context.Context, db *sql.DB) (store.WebRTCICEConfig, error) {
	var cfg store.WebRTCICEConfig
	rows, err := db.QueryContext(ctx, "SELECT `key`, JSON_UNQUOTE(value), JSON_TYPE(value) FROM global_settings WHERE `key` IN ('WEBRTC_STUN_SERVER','WEBRTC_TURN_SERVER','WEBRTC_TURNS_SERVER','WEBRTC_TURN_SECRET','WEBRTC_TURN_CREDENTIAL_TTL_SECONDS')")
	if err != nil {
		return cfg, errors.New("could not read ICE configuration")
	}
	defer rows.Close()
	for rows.Next() {
		var key, value, kind string
		if err := rows.Scan(&key, &value, &kind); err != nil {
			return cfg, errors.New("could not read ICE configuration")
		}
		if key == "WEBRTC_TURN_CREDENTIAL_TTL_SECONDS" {
			n, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				return cfg, errors.New("invalid ICE credential TTL")
			}
			cfg.CredentialTTLSeconds = max(1, n)
			continue
		}
		if kind != "STRING" {
			return cfg, errors.New("invalid ICE configuration value")
		}
		switch key {
		case "WEBRTC_STUN_SERVER":
			cfg.STUNServer = value
		case "WEBRTC_TURN_SERVER":
			cfg.TURNServer = value
		case "WEBRTC_TURNS_SERVER":
			cfg.TURNSServer = value
		case "WEBRTC_TURN_SECRET":
			cfg.TURNSecret = value
		}
	}
	if rows.Err() != nil {
		return cfg, errors.New("could not read ICE configuration")
	}
	return cfg, nil
}

func boundedTimeout(value, max time.Duration) time.Duration {
	if value <= 0 || value > max {
		return max
	}
	return value
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	enabled, err := telegramRequested(os.Environ())
	if err != nil {
		return err
	}
	if !enabled {
		return runWithNotifications(nil, nil)
	}
	transport := telegramTransport()
	defer transport.CloseIdleConnections()
	poll := new(queueReadiness)
	return runWithNotifications(func(ctx context.Context, db *sql.DB, photos notify.ScopedPhotoReader) (*notify.Worker, error) {
		return standaloneTelegram(ctx, observedQueue{store.Store{DB: db}, poll}, photos, transport)
	}, poll)
}

// Only an explicit caller can supply a worker bound to the service pool.
type notificationFactory func(context.Context, *sql.DB, notify.ScopedPhotoReader) (*notify.Worker, error)

func runWithNotifications(factory notificationFactory, poll *queueReadiness) error {
	env := os.Environ()
	if handled, err := dispatchRecordingCluster(env, factory != nil || poll != nil); handled {
		return err
	}
	cluster, err := connectionClusterConfig(env)
	if err != nil {
		return err
	}
	if cluster != nil && (factory != nil || poll != nil) {
		return errors.New("cluster sync disallows standalone notifications")
	}
	// Reject conflicting modes before dispatching to a supervisor or adopting pipes.
	if _, err := tuyaSyncRequested(env, os.Getenv("ZEROHOME_MYSQL_DSN"), false); err != nil {
		return err
	}
	worker, err := mediaWorkerConfig(env)
	if err != nil {
		return err
	}
	stagingRequested := stagingClusterRequested(env) || os.Getenv(stagingCLIEnableEnv) == "1"
	if factory != nil && (worker != nil || stagingRequested) {
		return errors.New("notifications require ordinary mode")
	}
	if factory != nil && os.Getenv("ZEROHOME_MYSQL_DSN") == "" {
		return errors.New("notifications require ZEROHOME_MYSQL_DSN")
	}
	if stagingRequested {
		if os.Getenv(cameraMotionControlEnv) == "1" {
			return errors.New("staging disallows camera motion control")
		}
		if motionS3Configured(env) {
			return errors.New("staging disallows motion S3 configuration")
		}
	}
	if stagingClusterRequested(env) {
		return runStagingCluster(env)
	}
	host, port := os.Getenv("HOST"), os.Getenv("PORT")
	dsn := os.Getenv("ZEROHOME_MYSQL_DSN")
	staging, err := loadStagingCLIConfig(host, port, dsn)
	if err != nil {
		return err
	}
	startupCtx := context.Background()
	var ctx context.Context
	var pipe stagingCLIRuntime
	var pipeDone <-chan struct{}
	errCLIPipeStopped := errStagingCLIPipeStopped
	if worker != nil {
		errCLIPipeStopped = errors.New("media worker pipe stopped unexpectedly")
		pipe, err = startMediaWorker(worker)
	} else if staging != nil {
		// Audit readiness output and adopt the media input before Go initializes
		// its network poller and before any DB or HTTP activity.
		if err := auditStagingCLIReadiness(); err != nil {
			return err
		}
		pipe, err = startStagingCLI(staging)
	}
	if err != nil {
		return err
	}
	if cluster != nil {
		var stop context.CancelFunc
		ctx, stop = signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		startupCtx = ctx
	}
	if pipe != nil {
		defer pipe.Close()
		pipeDone = pipe.Done()
		var stop, cancel context.CancelFunc
		ctx, stop = signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		startupCtx, cancel = context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		if staging != nil {
			if err := checkStagingCLIScratch(staging); err != nil {
				return err
			}
		}
		if err := pipe.WaitReady(startupCtx); err != nil {
			return errors.New("CLI media did not become ready")
		}
	}
	handler, db, photos, closeService, err := configureService(startupCtx, os.Getenv("ZEROHOME_APP_VERSION"), dsn, staging, pipe)
	if err != nil {
		return err
	}
	defer closeService()
	if worker != nil && worker.cameras != nil {
		// Join database monitors before closing their pool, even on listen failure.
		defer pipe.Close()
		if err := pipe.WaitReady(startupCtx); err != nil {
			return errCLIPipeStopped
		}
	}
	if host == "" {
		host = "127.0.0.1"
	}
	if port == "" {
		port = "8000"
	}
	srv := &http.Server{
		Addr: net.JoinHostPort(host, port), Handler: handler,
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second,
	}
	network := "tcp"
	if pipe != nil {
		select {
		case <-pipeDone:
			return errCLIPipeStopped
		default:
		}
		if startupCtx.Err() != nil {
			return errors.New("CLI media startup was interrupted or timed out")
		}
		network = "tcp4"
	}
	ln, err := (&net.ListenConfig{}).Listen(startupCtx, network, srv.Addr)
	if err != nil {
		return err
	}
	defer ln.Close()
	if ctx == nil {
		var stop context.CancelFunc
		ctx, stop = signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
	}
	if staging != nil {
		// A single bounded status record on the supervisor's private stdout,
		// separate from both diagnostic logs and the worker's media pipe.
		select {
		case <-pipeDone:
			return errCLIPipeStopped
		default:
		}
		if err := reportStagingCLIReady(ln.Addr().String()); err != nil {
			return err
		}
	}
	if cluster != nil {
		return runConnectionCluster(ctx, db, *cluster, newTuyaTransport, func(ctx context.Context, ready startupReadiness) error {
			srv.Handler = ordinaryReadiness(ctx, handler, db, ready)
			return serveHTTP(ctx, srv, ln, nil, nil)
		})
	}
	return runReadyService(ctx, db, photos, factory, func(ctx context.Context) error {
		if sessionCleanupRequested(os.Getenv("ZEROHOME_ENABLE_SESSION_CLEANUP"), db, staging) {
			stopCleanup := startCleanup(ctx, "session", time.Hour, store.Store{DB: db}.CleanupExpiredSessions)
			defer stopCleanup()
		}
		if db != nil && staging == nil && pipe == nil && notifyCleanupRequested(env) {
			stopRetention := startCleanup(ctx, "notification job", time.Hour, store.Store{DB: db}.CleanupNotificationJobs)
			defer stopRetention()
		}
		if staging == nil && pipe == nil {
			srv.Handler = ordinaryReadiness(ctx, handler, db, poll)
		}
		return serveHTTP(ctx, srv, ln, pipe, errCLIPipeStopped)
	})
}

// The listener and service are ready. Either side stopping cancels the other;
// both must finish before the caller's deferred closeService releases the DB.
func runReadyService(parent context.Context, db *sql.DB, photos notify.ScopedPhotoReader, factory notificationFactory, serve func(context.Context) error) (result error) {
	if factory == nil {
		return serve(parent)
	}
	if db == nil {
		return errors.New("notifications require a database")
	}
	if parent.Err() != nil {
		return nil
	}
	worker, err := factory(parent, db, photos)
	if err != nil || worker == nil {
		return notify.ErrInvalidWorker
	}
	ctx, cancel := context.WithCancel(parent)
	done := make(chan error, 1)
	go func() {
		err := worker.Run(ctx)
		cancel()
		done <- err
	}()
	defer func() {
		cancel()
		if workerErr := <-done; !onlyCancellation(workerErr, ctx.Err()) {
			result = errors.Join(result, workerErr)
		}
	}()
	return serve(ctx)
}

// Run may join cancellation with a failed final progress write. Don't hide it.
func onlyCancellation(err, canceled error) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, part := range joined.Unwrap() {
			if !onlyCancellation(part, canceled) {
				return false
			}
		}
		return true
	}
	return err == canceled
}

func serveHTTP(ctx context.Context, srv *http.Server, ln net.Listener, pipe stagingCLIRuntime, errCLIPipeStopped error) error {
	var pipeDone <-chan struct{}
	if pipe != nil {
		pipeDone = pipe.Done()
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()
	log.Printf("zerohome listening on %s", ln.Addr())
	var mediaErr error
	select {
	case err := <-done:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	case <-pipeDone:
		mediaErr = errCLIPipeStopped
	case <-ctx.Done():
	}
	shutdownCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	if pipe != nil {
		// Cancel media readers before draining HTTP; close the inherited
		// read end so a blocked producer is released as well.
		pipe.Close()
		if pipe.Err() != nil {
			mediaErr = errCLIPipeStopped
		}
	}
	if err := srv.Shutdown(shutdownCtx); err != nil {
		_ = srv.Close()
		return errors.Join(mediaErr, err)
	}
	if err := <-done; !errors.Is(err, http.ErrServerClosed) {
		return errors.Join(mediaErr, err)
	}
	return mediaErr
}

var errStagingCLIPipeStopped = errors.New("CLI media staging pipe stopped unexpectedly")
