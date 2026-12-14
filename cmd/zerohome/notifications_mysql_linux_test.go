package main

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/motionstore"
	"github.com/zerolink-m/zerohome-go/internal/notify"
	"github.com/zerolink-m/zerohome-go/internal/store"
	"github.com/zerolink-m/zerohome-go/internal/testmysql"
)

// Stop after a committed delivery drains the queue, or after observing a
// second denied poll. Never substitute a simulated settings or claim result.
type telegramMySQLProbe struct {
	store.Store
	stop   context.CancelFunc
	denied int
}

func (p *telegramMySQLProbe) StandaloneNotificationsEnabled(ctx context.Context) bool {
	enabled := p.Store.StandaloneNotificationsEnabled(ctx)
	if !enabled {
		p.denied++
		if p.denied == 2 {
			p.stop()
		}
	}
	return enabled
}

func (p *telegramMySQLProbe) ClaimNotificationJobs(ctx context.Context, node string, now int64, limit int, lease int64) ([]store.NotificationClaim, error) {
	claims, err := p.Store.ClaimNotificationJobs(ctx, node, now, limit, lease)
	if err == nil && len(claims) == 0 {
		p.stop()
	}
	return claims, err
}

// ZEROHOME_STORE_TEST_MYSQLD=/usr/sbin/mysqld go test -run '^TestStandaloneTelegramMySQL$' ./cmd/zerohome
// testmysql verifies the fresh datadir and private socket. No caller DSN or HTTP client.
func TestStandaloneTelegramMySQL(t *testing.T) {
	server := testmysql.Start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if _, err := server.Admin.ExecContext(ctx, "CREATE DATABASE telegram_fixture"); err != nil {
		t.Fatal(err)
	}
	db := server.Open(t, "telegram_fixture")
	exec := func(t *testing.T, query string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	for _, query := range []string{
		"CREATE TABLE global_settings (`key` VARCHAR(64) PRIMARY KEY, value JSON NOT NULL)",
		`CREATE TABLE users (id BIGINT PRIMARY KEY, role VARCHAR(16), email VARCHAR(255), push VARCHAR(16), push_metadata JSON)`,
		`CREATE TABLE cams (id BIGINT PRIMARY KEY, owner BIGINT)`,
		`CREATE TABLE invitations (device_type VARCHAR(16), device_id BIGINT, status VARCHAR(16), email VARCHAR(255), recipient_id BIGINT)`,
		`CREATE TABLE push_settings (user_id BIGINT, device_type VARCHAR(16), device_id BIGINT, enabled BOOLEAN, motion_detection_enabled BOOLEAN,
 motion_detect_person BOOLEAN, motion_min_confidence FLOAT, motion_min_object_size FLOAT)`,
		`CREATE TABLE motion_events (id BIGINT PRIMARY KEY, cam_id BIGINT, photo_key VARCHAR(255), object_type VARCHAR(16), confidence FLOAT, object_size FLOAT, photo_state VARCHAR(16), detected_at BIGINT)`,
		`CREATE TABLE notification_jobs (id BIGINT PRIMARY KEY, kind VARCHAR(32), device_type VARCHAR(16), device_id BIGINT, message TEXT, photo_key VARCHAR(255), payload JSON,
 state VARCHAR(16), attempts INT, available_at BIGINT, claimed_by VARCHAR(64), claimed_generation INT, updated_at BIGINT)`,
		`INSERT INTO cams VALUES (5,1)`,
		`INSERT INTO users VALUES (1,'user','owner@example.invalid','telegram','{"telegram":{"bot_token":"fixture","telegram_id":101}}'),
 (2,'user','guest@example.invalid','telegram','{"telegram":{"bot_token":"fixture","telegram_id":102}}')`,
		`INSERT INTO invitations VALUES ('cams',5,'accepted','guest@example.invalid',2)`,
		`INSERT INTO push_settings SELECT id,'cams',5,1,1,1,0,0 FROM users`,
		`INSERT INTO motion_events VALUES (1,5,'motion/5/event.jpg','person',1,1,'ready',UNIX_TIMESTAMP())`,
	} {
		exec(t, query)
	}
	photos, err := motionstore.Open(t.TempDir(), 8<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer photos.Close()
	const photo = "synthetic photo"
	if err := photos.Put("motion/5/event.jpg", []byte(photo)); err != nil {
		t.Fatal(err)
	}
	const optOut = "UPDATE global_settings SET value='false' WHERE `key`='NOTIFY_ENABLED'"
	const cluster = "UPDATE global_settings SET value='true' WHERE `key`='CLUSTER_ENABLED'"
	for _, tc := range []struct {
		name, beforeClaim, afterFirst string
		interrupt                     bool
		wantErr                       error
		chats                         []string
	}{
		{name: "drain", wantErr: context.Canceled, chats: []string{"101", "102"}},
		{name: "opt_out_before_poll", beforeClaim: optOut, wantErr: context.Canceled},
		{name: "cluster_before_poll", beforeClaim: cluster, wantErr: context.Canceled},
		{name: "opt_out_between_recipients", afterFirst: optOut, wantErr: notify.ErrClaimLost, chats: []string{"101"}},
		{name: "cluster_between_recipients", afterFirst: cluster, wantErr: notify.ErrClaimLost, chats: []string{"101"}},
		{name: "shutdown_during_second_request", interrupt: true, wantErr: context.Canceled, chats: []string{"101", "102"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec(t, `REPLACE INTO global_settings VALUES ('CLUSTER_ENABLED','false'),('NOTIFY_ENABLED','true')`)
			exec(t, `REPLACE INTO notification_jobs VALUES (1,'motion','cams',5,'fixture message','motion/5/event.jpg','{"user_ids":[1,2]}','pending',0,0,NULL,NULL,0)`)
			runCtx, stop := context.WithTimeout(ctx, 5*time.Second)
			defer stop()
			repo := &telegramMySQLProbe{Store: store.Store{DB: db}, stop: stop}
			var chats []string
			// The single delivery goroutine calls this capture directly. No delegate.
			capture := motionRoundTrip(func(r *http.Request) (*http.Response, error) {
				defer r.Body.Close()
				if r.Method != "POST" || r.URL.String() != "https://api.telegram.org/botfixture/sendPhoto" || r.ParseMultipartForm(1<<20) != nil {
					t.Error("unexpected Telegram request")
					return nil, notify.ErrDelivery
				}
				defer r.MultipartForm.RemoveAll()
				f, _, err := r.FormFile("photo")
				if err != nil {
					t.Error("missing photo")
					return nil, notify.ErrDelivery
				}
				defer f.Close()
				data, err := io.ReadAll(f)
				if err != nil || string(data) != photo || r.FormValue("caption") != "fixture message" {
					t.Error("incorrect attachment")
				}
				chats = append(chats, r.FormValue("chat_id"))
				if len(chats) == 1 && tc.afterFirst != "" {
					if _, err := db.ExecContext(r.Context(), tc.afterFirst); err != nil {
						t.Error(err)
						return nil, notify.ErrDelivery
					}
				}
				if len(chats) == 2 && tc.interrupt {
					stop()
					<-r.Context().Done()
					return nil, r.Context().Err()
				}
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"ok":true}`))}, nil
			})
			worker, err := standaloneTelegram(runCtx, repo, photos, capture)
			if err != nil {
				t.Fatal(err)
			}
			if tc.beforeClaim != "" {
				exec(t, tc.beforeClaim)
			}
			if err := worker.Run(runCtx); !errors.Is(err, tc.wantErr) {
				t.Fatalf("Run: %v", err)
			}
			if !slices.Equal(chats, tc.chats) {
				t.Fatalf("captured %d requests, expected %d", len(chats), len(tc.chats))
			}
			if db.Stats().InUse != 0 {
				t.Fatal("database still in use after Run")
			}
			var state, delivered string
			var attempts int
			var owner sql.NullString
			if err := db.QueryRowContext(ctx, `SELECT state,attempts,claimed_by,COALESCE(JSON_EXTRACT(payload,'$.delivered'),'') FROM notification_jobs WHERE id=1`).Scan(&state, &attempts, &owner, &delivered); err != nil {
				t.Fatal(err)
			}
			switch {
			case tc.beforeClaim != "":
				if repo.denied != 2 || state != "pending" || attempts != 0 || owner.Valid || delivered != "" {
					t.Fatal("disabled poll did not leave job untouched")
				}
			case tc.interrupt || tc.afterFirst != "":
				if state != "pending" || attempts != 1 || delivered != "[1]" {
					t.Fatal("missing committed partial delivery on shutdown")
				}
			default:
				if state != "sent" || attempts != 1 || owner.String != "standalone-telegram" {
					t.Fatal("job not settled by standalone worker")
				}
			}
		})
	}
	if err := db.Close(); err != nil || db.Stats().OpenConnections != 0 {
		t.Fatal("fixture pool did not close")
	}
	if _, err := server.Admin.ExecContext(ctx, "DROP DATABASE telegram_fixture"); err != nil {
		t.Fatal(err)
	}
}
