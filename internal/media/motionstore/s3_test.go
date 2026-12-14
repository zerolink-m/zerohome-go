package motionstore_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/motionstore"
	"github.com/zerolink-m/zerohome-go/internal/motion"
)

var _ motion.LocalPhotos = (*motionstore.S3)(nil)

const photoKey = "motion/7/snap-1.jpg"

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func openFake(t *testing.T, fn transportFunc) *motionstore.S3 {
	t.Helper()
	s, err := motionstore.OpenS3("https://store.invalid:443/prefix/", "photos", "TESTACCESS", "TESTSECRET", " ", 4, fn)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestS3ScopedMutations(t *testing.T) {
	s := openFake(t, func(*http.Request) (*http.Response, error) { t.Fatal("unexpected transport call"); return nil, nil })
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for _, mutate := range []func(context.Context, int64, string) error{
		func(ctx context.Context, id int64, key string) error {
			return s.PutScopedContext(ctx, id, key, []byte("jpeg"))
		},
		s.DeleteScopedContext,
	} {
		if err := mutate(t.Context(), 8, photoKey); err != motionstore.ErrInvalidKey {
			t.Fatalf("cross-camera mutation: %v", err)
		}
		if err := mutate(t.Context(), 7, "motion/7/../8/snap.jpg"); err != motionstore.ErrInvalidKey {
			t.Fatalf("traversal: %v", err)
		}
		if err := mutate(canceled, 7, photoKey); err != context.Canceled {
			t.Fatalf("canceled mutation: %v", err)
		}
	}
	if err := s.PutScopedContext(t.Context(), 7, photoKey, []byte("large")); err != motionstore.ErrTooLarge {
		t.Fatalf("oversized mutation: %v", err)
	}
}

func TestS3ScopedContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		calls := 0
		s := openFake(t, func(r *http.Request) (*http.Response, error) {
			calls++
			if r.Method != http.MethodGet || r.URL.Path != "/prefix/photos/"+photoKey || r.Header.Get("Authorization") == "" {
				t.Fatal("expected signed scoped GET")
			}
			<-r.Context().Done()
			return nil, errors.New("private transport error")
		})
		if _, err := s.GetScopedContext(ctx, 8, photoKey); err != motionstore.ErrInvalidKey {
			t.Fatalf("cross-camera read: %v", err)
		}
		start := time.Now()
		for range 2 { // The second call is already expired and must not reach transport.
			if data, err := s.GetScopedContext(ctx, 7, photoKey); data != nil || err != context.DeadlineExceeded {
				t.Fatalf("expired read returned %d bytes, err=%v", len(data), err)
			}
		}
		if calls != 1 || time.Since(start) != time.Second {
			t.Fatalf("calls=%d elapsed=%v", calls, time.Since(start))
		}
	})
}

func TestS3Lifecycle(t *testing.T) {
	var object *string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.RequestURI != "/prefix/photos/"+photoKey {
			t.Errorf("unexpected URI: %s", r.RequestURI)
		}
		data, err := io.ReadAll(r.Body)
		if err != nil || r.Header.Get("X-Amz-Content-Sha256") != fmt.Sprintf("%x", sha256.Sum256(data)) {
			t.Error("incorrect payload digest")
		}
		auth := r.Header.Get("Authorization")
		date := r.Header.Get("X-Amz-Date")
		if _, err := time.Parse("20060102T150405Z", date); err != nil || !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 Credential=TESTACCESS/"+date[:8]+"/test-region/s3/aws4_request,") || !strings.Contains(auth, "Signature=") {
			t.Error("expected signed request with configured region")
		}
		switch r.Method {
		case http.MethodPut:
			if r.Header.Get("Content-Type") != "image/jpeg" {
				t.Error("missing JPEG type")
			}
			value := string(data)
			object = &value
			w.WriteHeader(201)
		case http.MethodGet, http.MethodHead:
			if object == nil {
				w.WriteHeader(404)
			} else if r.Method == http.MethodGet {
				io.WriteString(w, *object)
			}
		case http.MethodDelete:
			if object == nil {
				w.WriteHeader(404)
			} else {
				object = nil
				w.WriteHeader(204)
			}
		default:
			t.Error("unexpected method")
			w.WriteHeader(405)
		}
	}))
	defer srv.Close()
	s, err := motionstore.OpenS3(srv.URL+"/prefix/", "photos", "TESTACCESS", "TESTSECRET", "test-region", 4, srv.Client().Transport)
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{"jpeg", ""} {
		if err := s.Put(photoKey, []byte(value)); err != nil {
			t.Fatal(err)
		}
		if ok, err := s.Exists(photoKey); err != nil || !ok {
			t.Fatalf("exists: %v %v", ok, err)
		}
		if data, err := s.GetScoped(7, photoKey); err != nil || data == nil || string(data) != value {
			t.Fatalf("get: %q %v", data, err)
		}
	}
	for range 2 {
		if err := s.Delete(photoKey); err != nil {
			t.Fatal(err)
		}
	}
	if ok, err := s.Exists(photoKey); err != nil || ok {
		t.Fatalf("exists: %v %v", ok, err)
	}
	if data, err := s.Get(photoKey); err != nil || data != nil {
		t.Fatalf("missing: %q %v", data, err)
	}
}

func TestS3RejectBeforeTransport(t *testing.T) {
	s := openFake(t, func(*http.Request) (*http.Response, error) {
		t.Fatal("unexpected request")
		return nil, nil
	})
	for _, key := range []string{"", "motion/07/a", "motion/0/a", "motion/7/../a", "motion/7/a%2Fb", "legacy/7/a", "motion/7/a?b", "motion/7/a\\b"} {
		_, get := s.Get(key)
		_, head := s.Exists(key)
		for _, err := range []error{get, head, s.Put(key, nil), s.Delete(key)} {
			if !errors.Is(err, motionstore.ErrInvalidKey) {
				t.Fatalf("%q: %v", key, err)
			}
		}
	}
	if _, err := s.GetScoped(8, photoKey); !errors.Is(err, motionstore.ErrInvalidKey) {
		t.Fatal(err)
	}
	if err := s.Put(photoKey, []byte("12345")); !errors.Is(err, motionstore.ErrTooLarge) {
		t.Fatal(err)
	}
	for _, endpoint := range []string{"", "ftp://host", "https://:80", "http://host:99999", "https://user:pass@host", "https://host?q", "https://host#frag", "http://host/../a", "http://host/%2e"} {
		if _, err := motionstore.OpenS3(endpoint, "photos", "a", "b", "", 4, nil); err != motionstore.ErrInvalidS3Config {
			t.Fatalf("accepted %q", endpoint)
		}
	}
	for _, limit := range []int64{-1, 0, math.MaxInt64} {
		if _, err := motionstore.OpenS3("https://store.invalid", "photos", "a", "b", "", limit, nil); err != motionstore.ErrInvalidLimit {
			t.Fatal(err)
		}
	}
}

type trackedBody struct {
	*strings.Reader
	closed bool
}

func (b *trackedBody) Close() error { b.closed = true; return nil }

func TestS3BoundedResponse(t *testing.T) {
	for _, tc := range []struct {
		status int
		length int64
		body   string
		read   int
		want   error
	}{
		{200, 5, "12345", 0, motionstore.ErrTooLarge},
		{200, -1, "123456789", 5, motionstore.ErrTooLarge},
		{200, 1, "123456789", 5, motionstore.ErrTooLarge},
		{200, 4, "123", 3, motionstore.ErrS3Request},
		{206, 1, "x", 0, motionstore.ErrS3Request},
		{307, -1, "TESTSECRET", 0, motionstore.ErrS3Request},
		{403, -1, "TESTSECRET", 0, motionstore.ErrS3Request},
	} {
		body := &trackedBody{Reader: strings.NewReader(tc.body)}
		s := openFake(t, func(r *http.Request) (*http.Response, error) {
			if _, ok := r.Context().Deadline(); !ok || r.URL.Host != "store.invalid" || !strings.Contains(r.Header.Get("Authorization"), "/us-east-1/s3/aws4_request") {
				t.Fatal("unexpected defaults")
			}
			return &http.Response{StatusCode: tc.status, ContentLength: tc.length, Body: body}, nil
		})
		data, err := s.Get(photoKey)
		if data != nil || !errors.Is(err, tc.want) || strings.Contains(err.Error(), "TESTSECRET") || !body.closed || len(tc.body)-body.Len() != tc.read {
			t.Fatalf("%+v: %q %v closed=%v remaining=%d", tc, data, err, body.closed, body.Len())
		}
	}
}

func TestS3TransportErrorIsPrivate(t *testing.T) {
	s := openFake(t, func(r *http.Request) (*http.Response, error) {
		return nil, errors.New("TESTSECRET " + r.Header.Get("Authorization"))
	})
	err := s.Put(photoKey, nil)
	if err != motionstore.ErrS3Request || strings.Contains(fmt.Sprintf("%v %+v %#v", err, s, s), "TEST") {
		t.Fatal("unredacted error or store")
	}
}
