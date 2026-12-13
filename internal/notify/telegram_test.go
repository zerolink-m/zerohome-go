package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

type telegramRoundTrip func(*http.Request) (*http.Response, error)

func (f telegramRoundTrip) RoundTrip(req *http.Request) (*http.Response, error) {
	defer req.Body.Close()
	return f(req)
}

type telegramLookup func(context.Context, store.NotificationClaim, int64) (store.NotificationTelegramTarget, error)

func (f telegramLookup) ResolveNotificationTelegram(ctx context.Context, c store.NotificationClaim, id int64) (store.NotificationTelegramTarget, error) {
	return f(ctx, c, id)
}

func telegramReply(code int, data string) *http.Response {
	return &http.Response{StatusCode: code, Header: http.Header{"Location": {"https://redirect.invalid/"}}, Body: io.NopCloser(strings.NewReader(data))}
}

func telegramFixture(t *testing.T) (TelegramSink, store.NotificationClaim, Message, *store.NotificationTelegramTarget) {
	t.Helper()
	claim := store.NotificationClaim{ID: 8, Generation: 3, NodeID: "test"}
	msg := Message{Kind: "motion", DeviceType: "cams", DeviceID: 5, Text: strings.Repeat("界", 1024) + " end", PhotoKey: "motion/5/test.jpg", Photo: []byte{0xff, 0xd8, 0xff, 0xd9}}
	target := &store.NotificationTelegramTarget{Kind: msg.Kind, DeviceType: msg.DeviceType, DeviceID: msg.DeviceID, PhotoKey: msg.PhotoKey, BotToken: "fake:token", ChatID: 42}
	s := TelegramSink{Resolver: telegramLookup(func(ctx context.Context, c store.NotificationClaim, id int64) (store.NotificationTelegramTarget, error) {
		if c != claim || id != 7 || ctx.Err() != nil {
			t.Fatal("wrong or canceled lookup")
		}
		return *target, nil
	}), Transport: telegramRoundTrip(func(*http.Request) (*http.Response, error) {
		t.Fatal("unexpected request")
		return nil, nil
	})}
	return s, claim, msg, target
}

func checkTelegramRequest(t *testing.T, r *http.Request, path string, timeout time.Duration) {
	t.Helper()
	deadline, ok := r.Context().Deadline()
	if !ok || time.Until(deadline) <= 0 || time.Until(deadline) > timeout || r.Method != "POST" || r.URL.String() != "https://api.telegram.org"+path {
		t.Fatal("wrong deadline, method or endpoint")
	}
}

func TestTelegramPhoto(t *testing.T) {
	for _, tc := range []struct {
		outcome string
		sent    bool
		err     error
		calls   int
	}{
		{"success", true, nil, 1},
		{"fallback", true, nil, 2},
		{"revoked", false, nil, 1},
		{"cancel", false, context.Canceled, 1},
	} {
		t.Run(tc.outcome, func(t *testing.T) {
			outcome := tc.outcome
			s, claim, msg, target := telegramFixture(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls := 0
			s.Transport = telegramRoundTrip(func(r *http.Request) (*http.Response, error) {
				calls++
				if calls == 2 && outcome == "fallback" {
					checkTelegramRequest(t, r, "/botfake:new/sendMessage", 5*time.Second)
					var body struct {
						ChatID int64  `json:"chat_id"`
						Text   string `json:"text"`
					}
					if r.Header.Get("Content-Type") != "application/json" || json.NewDecoder(r.Body).Decode(&body) != nil || body.ChatID != 84 || body.Text != msg.Text {
						t.Fatal("incorrect fallback text or stale destination")
					}
					return telegramReply(200, `{"ok":true}`), nil
				}
				checkTelegramRequest(t, r, "/botfake:token/sendPhoto", 20*time.Second)
				if r.ParseMultipartForm(4096) != nil || r.FormValue("chat_id") != "42" || r.FormValue("caption") != strings.Repeat("界", 1024) {
					t.Fatal("incorrect multipart fields")
				}
				defer r.MultipartForm.RemoveAll()
				file, h, err := r.FormFile("photo")
				if err != nil {
					t.Fatal("missing photo")
				}
				defer file.Close()
				data, err := io.ReadAll(file)
				if err != nil || !bytes.Equal(data, msg.Photo) || h.Header.Get("Content-Type") != "image/jpeg" || h.Filename != "photo.jpg" {
					t.Fatal("wrong attachment")
				}
				switch outcome {
				case "success":
					return telegramReply(200, `{"ok":true}`), nil
				case "revoked":
					*target = store.NotificationTelegramTarget{}
				case "cancel":
					cancel()
				case "fallback":
					target.ChatID, target.BotToken = 84, "fake:new"
				}
				return telegramReply(400, "fake:token"), nil
			})
			sent, err := s.Deliver(ctx, claim, msg, 7)
			if sent != tc.sent || err != tc.err || calls != tc.calls {
				t.Fatal("unexpected photo delivery outcome")
			}
		})
	}
}

func TestTelegramTextOnly(t *testing.T) {
	for _, mode := range []string{"key only", "deleted event", "wrong key", "oversized", "manual"} {
		t.Run(mode, func(t *testing.T) {
			s, claim, msg, target := telegramFixture(t)
			switch mode {
			case "key only":
				msg.Photo = nil
			case "deleted event":
				target.PhotoKey = ""
			case "wrong key":
				target.PhotoKey = "motion/5/other.jpg"
			case "oversized":
				msg.Photo = make([]byte, telegramPhotoLimit+1)
			case "manual":
				msg.Kind, target.Kind = "manual", "manual"
			}
			calls := 0
			s.Transport = telegramRoundTrip(func(r *http.Request) (*http.Response, error) {
				calls++
				checkTelegramRequest(t, r, "/botfake:token/sendMessage", 5*time.Second)
				return telegramReply(200, `{"ok":true}`), nil
			})
			if sent, err := s.Deliver(t.Context(), claim, msg, 7); !sent || err != nil || calls != 1 {
				t.Fatal("expected text only")
			}
		})
	}
}

func TestTelegramFailsClosed(t *testing.T) {
	s, claim, msg, target := telegramFixture(t)
	for _, token := range []string{"", "fake/token", "fake?token", "fake#token", "fake\ntoken"} {
		target.BotToken = token
		if sent, err := s.Deliver(t.Context(), claim, msg, 7); sent || err != nil {
			t.Fatal("invalid target not skipped")
		}
	}
	target.BotToken = "fake:token"
	target.DeviceID++
	if sent, err := s.Deliver(t.Context(), claim, msg, 7); sent || err != ErrDelivery {
		t.Fatal("device mismatch")
	}
	ctx, cancel := context.WithCancelCause(t.Context())
	s.Resolver = telegramLookup(func(context.Context, store.NotificationClaim, int64) (store.NotificationTelegramTarget, error) {
		return *target, errors.New("fake:token")
	})
	if sent, err := s.Deliver(ctx, claim, msg, 7); sent || err != ErrDelivery {
		t.Fatal("raw resolver error")
	}
	s.Resolver = telegramLookup(func(context.Context, store.NotificationClaim, int64) (store.NotificationTelegramTarget, error) {
		cancel(errors.New("fake:token"))
		return *target, nil
	})
	if sent, err := s.Deliver(ctx, claim, msg, 7); sent || err != context.Canceled {
		t.Fatal("cancellation ignored")
	}
	s.Transport = nil
	if sent, err := s.Deliver(t.Context(), claim, msg, 7); sent || err != ErrDelivery {
		t.Fatal("missing transport accepted")
	}
}

func TestTelegramUnconfirmed(t *testing.T) {
	for _, tc := range []struct {
		code int
		body string
	}{
		{0, ""}, {307, `{"ok":true}`}, {500, "fake:token"}, {200, `{"ok":false}`}, {200, `{"ok":true} trailing`}, {200, strings.Repeat(" ", telegramReplyLimit) + `{"ok":true}`},
	} {
		s, claim, msg, _ := telegramFixture(t)
		msg.Photo = nil
		calls := 0
		s.Transport = telegramRoundTrip(func(r *http.Request) (*http.Response, error) {
			calls++
			if calls > 1 {
				t.Fatal("redirect or retry")
			}
			if tc.code == 0 {
				return nil, errors.New(r.URL.String())
			}
			return telegramReply(tc.code, tc.body), nil
		})
		if sent, err := s.Deliver(t.Context(), claim, msg, 7); sent || err != ErrDelivery || calls != 1 {
			t.Fatalf("unconfirmed reply %d not redacted or accepted", tc.code)
		}
	}
}
