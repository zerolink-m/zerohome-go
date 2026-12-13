package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"reflect"
	"regexp"
	"strconv"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

const (
	telegramPhotoLimit = 10 << 20
	telegramReplyLimit = 64 << 10
)

// The token is part of a URL path segment, never an arbitrary URL component.
var telegramToken = regexp.MustCompile(`^[A-Za-z0-9_:-]{1,255}$`)

// TelegramResolver must check the live claim, current permissions, channel and
// event for every request. A zero target means the recipient should be skipped.
type TelegramResolver interface {
	ResolveNotificationTelegram(context.Context, store.NotificationClaim, int64) (store.NotificationTelegramTarget, error)
}

// TelegramRepository keeps claims, job snapshots and live authorization on
// the same backing store.
type TelegramRepository interface {
	Queue
	JobLoader
	TelegramResolver
}

// NewTelegramWorker composes an inert batch worker. The caller owns the
// bounded photo reader and trusted, non-logging transport. Invoke DeliverBatch
// only while authorized and cancel its context on loss of external ownership.
func NewTelegramWorker(repo TelegramRepository, photos ScopedPhotoReader, transport http.RoundTripper, nodeID string, concurrency int) (*Worker, error) {
	for _, dep := range []any{repo, photos, transport} {
		// An interface containing a nil pointer or function is not itself nil.
		v := reflect.ValueOf(dep)
		switch v.Kind() {
		case reflect.Invalid:
			return nil, ErrInvalidWorker
		case reflect.Pointer, reflect.Func, reflect.Map, reflect.Slice, reflect.Chan:
			if v.IsNil() {
				return nil, ErrInvalidWorker
			}
		}
	}
	return NewWorker(repo, MySQLSource{Store: repo, Photos: photos},
		TelegramSink{Resolver: repo, Transport: transport}, nodeID, concurrency)
}

var _ TelegramRepository = store.Store{}
var _ Sink = TelegramSink{}

// TelegramSink requires an explicitly supplied trusted transport. It sees
// credentials and private content, must not log them, and must honor cancellation.
// Only prepared photo bytes are used; keys are never opened as paths or URLs.
type TelegramSink struct {
	Resolver  TelegramResolver
	Transport http.RoundTripper
}

func (s TelegramSink) Deliver(ctx context.Context, claim store.NotificationClaim, msg Message, id int64) (bool, error) {
	if s.Resolver == nil || s.Transport == nil {
		return false, ErrDelivery
	}
	if id <= 0 {
		return false, nil
	}
	photo := msg.Kind == "motion" && msg.DeviceType == "cams" && msg.PhotoKey != "" && len(msg.Photo) > 0 && len(msg.Photo) <= telegramPhotoLimit
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		target, err := s.Resolver.ResolveNotificationTelegram(ctx, claim, id)
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if errors.Is(err, store.ErrNotificationClaimUnavailable) {
			return false, ErrClaimLost
		}
		if err != nil {
			return false, ErrDelivery
		}
		if target.ChatID <= 0 || !telegramToken.MatchString(target.BotToken) {
			return false, nil
		}
		if target.Kind != msg.Kind || target.DeviceType != msg.DeviceType || target.DeviceID != msg.DeviceID {
			return false, ErrDelivery
		}
		if photo && target.PhotoKey == msg.PhotoKey {
			if s.sendPhoto(ctx, target, msg) {
				return true, nil
			}
			// As in push.py, fall back once to full text, but recheck even
			// for this second request: the photo attempt may take 20 seconds.
			photo = false
			continue
		}
		body, err := json.Marshal(struct {
			ChatID int64  `json:"chat_id"`
			Text   string `json:"text"`
		}{target.ChatID, msg.Text})
		if err != nil || !s.post(ctx, target.BotToken, "sendMessage", "application/json", body, 5*time.Second) {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			return false, ErrDelivery
		}
		return true, nil
	}
}

func (s TelegramSink) sendPhoto(ctx context.Context, target store.NotificationTelegramTarget, msg Message) bool {
	caption := msg.Text
	count := 0
	for i := range caption {
		if count == 1024 {
			caption = caption[:i]
			break
		}
		count++
	}
	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	if w.WriteField("chat_id", strconv.FormatInt(target.ChatID, 10)) != nil || w.WriteField("caption", caption) != nil {
		return false
	}
	part, err := w.CreatePart(textproto.MIMEHeader{
		"Content-Disposition": {`form-data; name="photo"; filename="photo.jpg"`},
		"Content-Type":        {"image/jpeg"},
	})
	if err != nil {
		return false
	}
	if _, err := part.Write(msg.Photo); err != nil || w.Close() != nil {
		return false
	}
	return s.post(ctx, target.BotToken, "sendPhoto", w.FormDataContentType(), body.Bytes(), 20*time.Second)
}

func (s TelegramSink) post(ctx context.Context, token, method, contentType string, body []byte, timeout time.Duration) bool {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://api.telegram.org/bot"+token+"/"+method, bytes.NewReader(body))
	if err != nil || ctx.Err() != nil {
		return false
	}
	req.Header.Set("Content-Type", contentType)
	// One round trip only: no redirect handling, default client or URL errors
	// escaping into the worker. Require an explicit provider acknowledgment.
	resp, err := s.Transport.RoundTrip(req)
	if resp == nil || resp.Body == nil {
		return false
	}
	defer resp.Body.Close()
	if err != nil || resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return false
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, telegramReplyLimit+1))
	var reply struct {
		OK bool `json:"ok"`
	}
	return err == nil && len(data) <= telegramReplyLimit && json.Unmarshal(data, &reply) == nil && reply.OK
}
