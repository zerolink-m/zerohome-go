package notify_test

import (
	"context"
	"database/sql"
	"encoding/json"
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
)

// Like TestStagingMySQLNotificationPipeline, opt in with ZEROHOME_NOTIFY_TEST_MYSQLD.
func TestTelegramWorkerMySQL(t *testing.T) {
	db := stagingMySQL(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	stagingExec(t, ctx, db, `ALTER TABLE users ADD push VARCHAR(16), ADD push_metadata JSON`)
	stagingExec(t, ctx, db, `UPDATE users SET push='telegram', push_metadata=JSON_OBJECT('telegram', JSON_OBJECT('bot_token','fixture','telegram_id',1000+id))`)
	s := store.Store{DB: db}
	photos, err := motionstore.Open(t.TempDir(), 10<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer photos.Close()
	worker := func(t *testing.T, capture *telegramCapture) *notify.Worker {
		t.Helper()
		w, err := notify.NewTelegramWorker(s, photos, capture, stagingNode, 1)
		if err != nil {
			t.Fatal(err)
		}
		return w
	}
	t.Run("poll_until_idle", func(t *testing.T) {
		jobID, text := stagingMotionJob(t, ctx, db, s, stagingOwner)
		pollCtx, stop := context.WithTimeout(t.Context(), 10*time.Second)
		defer stop()
		queue := &stopOnIdleQueue{Store: s, stop: stop}
		capture := &telegramCapture{t: t, db: db, text: text}
		w, err := notify.NewTelegramWorker(queue, photos, capture, stagingNode, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Run(pollCtx); !errors.Is(err, context.Canceled) || queue.polls != 2 {
			t.Fatalf("polling ended after %d polls: %v", queue.polls, err)
		}
		stagingSettled(t, ctx, db, jobID, 1)
		capture.assert("text:1001")
	})
	t.Run("revoke_and_retry", func(t *testing.T) {
		jobID, text := stagingMotionJob(t, ctx, db, s, stagingOwner, stagingRevoked, stagingRetry)
		var write store.MotionWriteResult
		if err := db.QueryRowContext(ctx, `SELECT e.id,e.photo_key FROM motion_events e JOIN notification_jobs j ON j.photo_key=e.photo_key AND j.device_id=e.cam_id WHERE j.id=?`, jobID).Scan(&write.EventID, &write.PhotoKey); err != nil {
			t.Fatal(err)
		}
		if err := photos.Put(write.PhotoKey, []byte(fixtureJPEG)); err != nil {
			t.Fatal(err)
		}
		if ok, err := s.FinalizeMotionPhoto(ctx, stagingCameraID, write, store.MotionPhotoReady); err != nil || !ok {
			t.Fatalf("finalize photo: %v, %v", ok, err)
		}
		// Revoke the next recipient during the owner's request, after snapshot and photo load.
		capture := &telegramCapture{t: t, db: db, text: text, firstSQL: `DELETE FROM invitations WHERE email='revoked@example.invalid'`, failRetry: true}
		stagingBatch(t, ctx, worker(t, capture), 1, notify.ErrDelivery)
		capture.assert("photo:1001", "photo:1004", "text:1004")
		var state string
		var attempts, delay int64
		var delivered []byte
		if err := db.QueryRowContext(ctx, `SELECT state, attempts, available_at-updated_at, JSON_EXTRACT(payload,'$.delivered') FROM notification_jobs WHERE id=?`, jobID).Scan(&state, &attempts, &delay, &delivered); err != nil {
			t.Fatal(err)
		}
		if state != "pending" || attempts != 1 || delay != 15 {
			t.Fatalf("retry row = %s/%d/%d", state, attempts, delay)
		}
		stagingAssertIDs(t, delivered, []int64{stagingOwner})
		stagingExec(t, ctx, db, `UPDATE notification_jobs SET available_at=UNIX_TIMESTAMP()-1 WHERE id=?`, jobID)
		retry := &telegramCapture{t: t, db: db, text: text}
		w := worker(t, retry)
		stagingBatch(t, ctx, w, 1, nil)
		stagingSettled(t, ctx, db, jobID, 2)
		stagingBatch(t, ctx, w, 0, nil)
		retry.assert("photo:1004")
	})
	t.Run("claim_expires_between_recipients", func(t *testing.T) {
		jobID, text := stagingMotionJob(t, ctx, db, s, stagingOwner, stagingRetry)
		capture := &telegramCapture{t: t, db: db, text: text, firstSQL: `UPDATE notification_jobs SET available_at=0 WHERE state='sending'`}
		stagingBatch(t, ctx, worker(t, capture), 1, notify.ErrClaimLost)
		capture.assert("text:1001")
		var delivered []byte
		if err := db.QueryRowContext(ctx, `SELECT JSON_EXTRACT(payload,'$.delivered') FROM notification_jobs WHERE id=? AND state='pending'`, jobID).Scan(&delivered); err != nil {
			t.Fatal(err)
		}
		stagingAssertIDs(t, delivered, []int64{stagingOwner})
	})
}

// Stop on the first empty database result, not a timer that might race delivery.
type stopOnIdleQueue struct {
	store.Store
	stop  context.CancelFunc
	polls int
}

func (q *stopOnIdleQueue) ClaimNotificationJobs(ctx context.Context, node string, now int64, limit int, ttl int64) ([]store.NotificationClaim, error) {
	q.polls++
	claims, err := q.Store.ClaimNotificationJobs(ctx, node, now, limit, ttl)
	if err == nil && len(claims) == 0 {
		q.stop()
	}
	return claims, err
}

const fixtureJPEG = "\xff\xd8synthetic photo\xff\xd9"

// No client or network delegate. One serial worker writes; assertions run after the batch.
type telegramCapture struct {
	t              *testing.T
	db             *sql.DB
	text, firstSQL string
	failRetry      bool
	calls          []string
}

func (c *telegramCapture) RoundTrip(r *http.Request) (*http.Response, error) {
	defer r.Body.Close()
	if r.Method != "POST" || r.URL.Scheme != "https" || r.URL.Host != "api.telegram.org" {
		c.t.Error("unexpected Telegram destination")
	}
	var call string
	switch r.URL.Path {
	case "/botfixture/sendPhoto":
		if err := r.ParseMultipartForm(1 << 20); err != nil {
			c.t.Error(err)
			return nil, err
		}
		defer r.MultipartForm.RemoveAll()
		f, _, err := r.FormFile("photo")
		if err != nil {
			c.t.Error(err)
			return nil, err
		}
		defer f.Close()
		photo, err := io.ReadAll(f)
		if err != nil || string(photo) != fixtureJPEG || r.FormValue("caption") != c.text {
			c.t.Error("wrong photo or caption")
		}
		call = "photo:" + r.FormValue("chat_id")
	case "/botfixture/sendMessage":
		var body struct {
			Chat json.Number `json:"chat_id"`
			Text string      `json:"text"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Text != c.text {
			c.t.Error("wrong text body")
		}
		call = "text:" + body.Chat.String()
	default:
		c.t.Error("unexpected Telegram method or token")
	}
	c.calls = append(c.calls, call)
	if len(c.calls) == 1 && c.firstSQL != "" {
		result, err := c.db.ExecContext(r.Context(), c.firstSQL)
		if err != nil {
			c.t.Error(err)
			return nil, err
		}
		if n, err := result.RowsAffected(); err != nil || n != 1 {
			c.t.Errorf("fixture mutation affected %d rows: %v", n, err)
		}
	}
	reply := `{"ok":true}`
	if c.failRetry && (call == "photo:1004" || call == "text:1004") {
		reply = `{"ok":false}`
	}
	return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(reply))}, nil
}
func (c *telegramCapture) assert(want ...string) {
	c.t.Helper()
	if !slices.Equal(c.calls, want) {
		c.t.Fatalf("requests = %v; want %v", c.calls, want)
	}
}
