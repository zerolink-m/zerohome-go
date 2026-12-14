package main

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/notify"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const telegramEnv = "ZEROHOME_TELEGRAM_NOTIFICATIONS"
const telegramHost = "api.telegram.org"

func telegramRequested(env []string) (bool, error) {
	var enabled, incompatible bool
	for _, entry := range env {
		key, value, _ := strings.Cut(entry, "=")
		switch {
		case key == telegramEnv:
			switch value {
			case "", "0":
			case "standalone-v1":
				enabled = true
			default:
				return false, errors.New("invalid " + telegramEnv + ": expected standalone-v1 or 0")
			}
		case strings.HasPrefix(key, "ZEROHOME_STAGING_"), strings.HasPrefix(key, "ZEROHOME_CLUSTER"), strings.HasPrefix(key, "ZEROHOME_NODE_"), strings.HasPrefix(key, "ZEROHOME_MEDIA_"), strings.HasPrefix(key, "ZEROHOME_TELEGRAM_"):
			incompatible = true
		case strings.HasPrefix(key, "ZEROHOME_ALLOW_QUIESCENT_") && value == "1":
			incompatible = true
		}
	}
	if enabled && incompatible {
		return false, errors.New("notifications require exclusive ordinary standalone mode")
	}
	return enabled, nil
}

// Reuse the direct public-IPv4 dialer (no environment proxy or second lookup).
// TelegramSink calls RoundTrip exactly once per POST, never http.Client.Do.
func telegramTransport() *http.Transport {
	tr := motionTransport(telegramHost, net.DefaultResolver.LookupNetIP, (&net.Dialer{Timeout: 5 * time.Second}).DialContext)
	tr.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, ServerName: telegramHost}
	tr.MaxResponseHeaderBytes = 64 << 10
	tr.DisableKeepAlives = true
	return tr
}

type telegramPOST struct{ next http.RoundTripper }

func (t telegramPOST) RoundTrip(req *http.Request) (*http.Response, error) {
	u := req.URL
	if req.Method != http.MethodPost || u.Scheme != "https" || u.Host != telegramHost || req.Host != telegramHost || u.User != nil || u.Opaque != "" || u.RawQuery != "" || u.Fragment != "" {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, notify.ErrDelivery
	}
	resp, err := t.next.RoundTrip(req)
	if err != nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		return nil, notify.ErrDelivery
	}
	return resp, nil
}

type standaloneRepository interface {
	notify.TelegramRepository
	StandaloneNotificationsEnabled(context.Context) bool
}

// This is a fail-closed settings check, not a distributed lease. Operators
// must stop this process before changing mode or handing off queue ownership.
type standaloneQueue struct{ standaloneRepository }

func (q standaloneQueue) ClaimNotificationJobs(ctx context.Context, node string, now int64, limit int, lease int64) ([]store.NotificationClaim, error) {
	if !q.StandaloneNotificationsEnabled(ctx) {
		return nil, notify.ErrClaim
	}
	return q.standaloneRepository.ClaimNotificationJobs(ctx, node, now, limit, lease)
}

func (q standaloneQueue) ResolveNotificationTelegram(ctx context.Context, c store.NotificationClaim, id int64) (store.NotificationTelegramTarget, error) {
	if !q.StandaloneNotificationsEnabled(ctx) {
		return store.NotificationTelegramTarget{}, store.ErrNotificationClaimUnavailable
	}
	return q.standaloneRepository.ResolveNotificationTelegram(ctx, c, id)
}

func standaloneTelegram(ctx context.Context, repo standaloneRepository, photos notify.ScopedPhotoReader, transport http.RoundTripper) (*notify.Worker, error) {
	if transport == nil || photos == nil || !repo.StandaloneNotificationsEnabled(ctx) {
		return nil, notify.ErrInvalidWorker
	}
	return notify.NewTelegramWorker(standaloneQueue{repo}, photos, telegramPOST{transport}, "standalone-telegram", 1)
}
