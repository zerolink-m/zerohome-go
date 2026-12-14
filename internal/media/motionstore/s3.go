package motionstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/signer/v4"
)

var (
	ErrInvalidS3Config = errors.New("invalid motion S3 configuration")
	ErrS3Request       = errors.New("motion S3 request failed")
	safeSegment        = regexp.MustCompile(`^[A-Za-z0-9._~-]+$`)
)

// S3 is a concurrent path-style photo store. It uses only explicitly provided
// credentials and never looks up a default endpoint or credential chain.
type S3 struct {
	base           string
	region         string
	credentials    aws.Credentials
	signer         *v4.Signer
	transport      http.RoundTripper
	maxObjectBytes int64
}

// OpenS3 validates trusted configuration without contacting the endpoint.
// A nil transport uses http.DefaultTransport. The caller owns the transport.
func OpenS3(endpoint, bucket, accessKey, secretKey, region string, maxObjectBytes int64, transport http.RoundTripper) (*S3, error) {
	if maxObjectBytes <= 0 || maxObjectBytes == math.MaxInt64 {
		return nil, ErrInvalidLimit
	}
	region = strings.TrimSpace(region)
	if region == "" {
		region = "us-east-1"
	}
	u, err := url.Parse(endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
		u.User != nil || strings.ContainsAny(endpoint, "?#%") || strings.HasSuffix(u.Host, ":") ||
		!safeSegment.MatchString(bucket) || bucket == "." || bucket == ".." ||
		!safeSegment.MatchString(region) || !safeSegment.MatchString(accessKey) || strings.TrimSpace(secretKey) == "" {
		return nil, ErrInvalidS3Config
	}
	if u.Port() != "" {
		port, err := strconv.ParseUint(u.Port(), 10, 16)
		if err != nil || port == 0 {
			return nil, ErrInvalidS3Config
		}
		if (u.Scheme == "https" && port == 443) || (u.Scheme == "http" && port == 80) {
			u.Host = strings.TrimSuffix(u.Host, ":"+u.Port())
		}
	}
	u.Path = strings.TrimRight(u.Path, "/")
	for _, part := range strings.Split(u.Path, "/")[1:] {
		if !safeSegment.MatchString(part) || part == "." || part == ".." {
			return nil, ErrInvalidS3Config
		}
	}
	if transport == nil {
		transport = http.DefaultTransport
	}
	return &S3{
		base:           u.String() + "/" + bucket + "/",
		region:         region,
		credentials:    aws.Credentials{AccessKeyID: accessKey, SecretAccessKey: secretKey},
		transport:      transport,
		maxObjectBytes: maxObjectBytes,
		signer: v4.NewSigner(func(o *v4.SignerOptions) {
			o.DisableURIPathEscaping = true
		}),
	}, nil
}

func (S3) String() string   { return "motionstore.S3" }
func (S3) GoString() string { return "motionstore.S3" }

// Put publishes the complete JPEG in one request. As with any remote write,
// a lost response does not prove that the server discarded the object.
func (s *S3) Put(key string, data []byte) error {
	_, err := s.request(http.MethodPut, key, data)
	return err
}

func (s *S3) Delete(key string) error {
	_, err := s.request(http.MethodDelete, key, nil)
	return err
}

func (s *S3) Exists(key string) (bool, error) {
	data, err := s.request(http.MethodHead, key, nil)
	return data != nil, err
}

// Get returns nil for a missing object and non-nil bytes for an empty one.
func (s *S3) Get(key string) ([]byte, error) {
	return s.request(http.MethodGet, key, nil)
}

func (s *S3) GetScoped(cameraID int64, key string) ([]byte, error) {
	return s.GetScopedContext(context.Background(), cameraID, key)
}

// PutScopedContext writes only within cameraID's namespace. Even cancellation
// can leave a complete object if the response was lost.
func (s *S3) PutScopedContext(ctx context.Context, cameraID int64, key string, data []byte) error {
	_, err := s.scopedRequest(ctx, cameraID, http.MethodPut, key, data)
	return err
}

// DeleteScopedContext removes a camera-scoped object idempotently.
func (s *S3) DeleteScopedContext(ctx context.Context, cameraID int64, key string) error {
	_, err := s.scopedRequest(ctx, cameraID, http.MethodDelete, key, nil)
	return err
}

// GetScopedContext bounds the camera-scoped GET by both ctx and the store timeout.
func (s *S3) GetScopedContext(ctx context.Context, cameraID int64, key string) ([]byte, error) {
	return s.scopedRequest(ctx, cameraID, http.MethodGet, key, nil)
}

func (s *S3) scopedRequest(ctx context.Context, cameraID int64, method, key string, data []byte) ([]byte, error) {
	if _, err := scopedFilename(cameraID, key); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	photo, err := s.requestContext(ctx, method, key, data)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return photo, err
}

func (s *S3) request(method, key string, data []byte) ([]byte, error) {
	return s.requestContext(context.Background(), method, key, data)
}

func (s *S3) requestContext(ctx context.Context, method, key string, data []byte) ([]byte, error) {
	if _, _, err := splitKey(key); err != nil {
		return nil, err
	}
	if int64(len(data)) > s.maxObjectBytes {
		return nil, ErrTooLarge
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, s.base+key, bytes.NewReader(data))
	if err != nil {
		return nil, ErrS3Request
	}
	if method == http.MethodPut {
		req.Header.Set("Content-Type", "image/jpeg")
	}
	req.Header.Set("Accept-Encoding", "identity")
	sum := sha256.Sum256(data)
	hash := hex.EncodeToString(sum[:])
	req.Header.Set("X-Amz-Content-Sha256", hash)
	if err := s.signer.SignHTTP(ctx, s.credentials, req, hash, "s3", s.region, time.Now()); err != nil {
		return nil, ErrS3Request
	}
	// Never follow a redirect with a signed request. Transport errors and
	// response bodies can contain credentials; expose only method and status.
	resp, err := s.transport.RoundTrip(req)
	if err != nil {
		return nil, ErrS3Request
	}
	defer resp.Body.Close()
	status := resp.StatusCode
	if status == http.StatusNotFound && method != http.MethodPut {
		return nil, nil
	}
	switch method {
	case http.MethodPut:
		if status == 200 || status == 201 || status == 204 {
			return nil, nil
		}
	case http.MethodDelete:
		if status == 200 || status == 202 || status == 204 {
			return nil, nil
		}
	case http.MethodHead:
		if status == 200 {
			return []byte{}, nil
		}
	case http.MethodGet:
		if status == 200 {
			if resp.ContentLength > s.maxObjectBytes {
				return nil, ErrTooLarge
			}
			body, err := io.ReadAll(io.LimitReader(resp.Body, s.maxObjectBytes+1))
			if int64(len(body)) > s.maxObjectBytes {
				return nil, ErrTooLarge
			}
			if err != nil || (resp.ContentLength >= 0 && resp.ContentLength != int64(len(body))) {
				return nil, ErrS3Request
			}
			return body, nil
		}
	}
	return nil, fmt.Errorf("%w: %s HTTP %d", ErrS3Request, method, status)
}
