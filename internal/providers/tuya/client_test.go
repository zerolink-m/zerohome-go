package tuya

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const (
	fakeAccessID = "synthetic-id"
	fakeSecret   = "synthetic-secret"
	fakeToken    = "synthetic-token"
	fakeTokenOK  = `{"success":true,"result":{"access_token":"synthetic-token","expire_time":7200}}`
)

// The TLS transport can only dial the synthetic server. Requests still carry
// the configured Tuya origin, and the fixture certificate is verified.
func syntheticClient(t *testing.T, timeout time.Duration, handler http.HandlerFunc) *Client {
	t.Helper()
	srv := httptest.NewTLSServer(handler)
	t.Cleanup(srv.Close)
	transport := srv.Client().Transport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.TLSClientConfig.ServerName = "example.com" // httptest certificate
	transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr != "openapi.tuyaeu.com:443" {
			return nil, errors.New("synthetic fixture received unexpected origin")
		}
		return (&net.Dialer{}).DialContext(ctx, network, srv.Listener.Addr().String())
	}
	t.Cleanup(transport.CloseIdleConnections)
	client, err := NewClient(ClientConfig{
		Endpoint: "eu", AccessID: fakeAccessID, AccessSecret: fakeSecret, Timeout: timeout,
	}, transport)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

type testRoundTripper func(*http.Request) (*http.Response, error)

func (f testRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestCloudClientRejectsUnverifiedEndpointOrMissingTransport(t *testing.T) {
	cfg := ClientConfig{AccessID: fakeAccessID, AccessSecret: fakeSecret}
	var calls int
	transport := testRoundTripper(func(*http.Request) (*http.Response, error) {
		calls++
		return nil, errors.New("unexpected request")
	})
	for _, endpoint := range []string{"", "http://openapi.tuyaeu.com", "https://openapi.tuyaeu.com:443",
		"https://openapi.tuyaeu.com@localhost", "https://openapi.tuyaeu.com/?query=secret",
		"https://openapi.tuyaeu.com/#secret", "openapi.tuyaeu.com.example", "https://localhost", "eu/extra"} {
		cfg.Endpoint = endpoint
		if _, err := NewClient(cfg, transport); err == nil {
			t.Errorf("accepted unverified endpoint %q", endpoint)
		}
	}
	cfg.Endpoint = "https://openapi.tuyaeu.com/"
	for _, missing := range []http.RoundTripper{nil, (*http.Transport)(nil), testRoundTripper(nil)} {
		if _, err := NewClient(cfg, missing); err == nil {
			t.Fatal("accepted missing transport")
		}
	}
	client, err := NewClient(cfg, transport)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"https://localhost", "//localhost", "/%2Flocalhost", "/v1.0/token/secret",
		"/v1.0/%74oken", "/other/%2e%2e/v1.0/token", "/path?#secret"} {
		if _, err := client.Do(context.Background(), "GET", path, nil, nil); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("Do(%q) error = %v", path, err)
		}
	}
	if calls != 0 {
		t.Fatalf("invalid input or construction triggered %d requests", calls)
	}
}

func TestCloudClientSignsTokenAndAuthenticatedRequests(t *testing.T) {
	var tokenCalls, apiCalls atomic.Int32
	noncePattern := regexp.MustCompile(`^[0-9a-f]{12}4[0-9a-f]{3}[89ab][0-9a-f]{15}$`)
	query := map[string]any{"name": "a b+&", "on": true}
	body := Object{{"z", "✓"}, {"a", true}}
	client := syntheticClient(t, 0, func(w http.ResponseWriter, r *http.Request) {
		in := Request{AccessID: fakeAccessID, AccessSecret: fakeSecret,
			TimestampMS: r.Header.Get("t"), Nonce: r.Header.Get("nonce")}
		result := fakeTokenOK
		if r.URL.Path == tokenPath {
			tokenCalls.Add(1)
			in.Method, in.Path, in.TokenEndpoint = "GET", tokenPath, true
			in.Query = map[string]any{"grant_type": 1}
		} else {
			apiCalls.Add(1)
			in.Method, in.Path, in.AccessToken = "POST", "/v1.0/devices/test%20device", fakeToken
			in.Query, in.Body = query, body
			result = `{"success":true,"result":{"ok":true}}`
		}
		signed, err := SignRequest(in)
		wireBody, readErr := io.ReadAll(r.Body)
		if err != nil || readErr != nil || r.Host != "openapi.tuyaeu.com" || r.Method != signed.Method ||
			r.RequestURI != signed.Target || string(wireBody) != string(signed.Body) || !noncePattern.MatchString(in.Nonce) {
			t.Error("wire request did not match expected signed input")
		}
		for k, want := range signed.Headers {
			if r.Header.Get(k) != want {
				t.Errorf("wrong %s header", k)
			}
		}
		if in.TokenEndpoint && r.Header.Get("access_token") != "" {
			t.Error("access token sent to the token endpoint")
		}
		fmt.Fprint(w, result)
	})
	var wg sync.WaitGroup
	for range 6 {
		wg.Go(func() {
			result, err := client.Do(context.Background(), "post", "/v1.0/devices/test%20device", query, body)
			if err != nil || string(result) != `{"ok":true}` {
				t.Errorf("unexpected result %s or error %v", result, err)
			}
		})
	}
	wg.Wait()
	if tokenCalls.Load() != 1 || apiCalls.Load() != 6 {
		t.Fatalf("token calls = %d, API calls = %d", tokenCalls.Load(), apiCalls.Load())
	}
}

func TestCloudClientRefreshAndInvalidTokenRetry(t *testing.T) {
	for _, failedRefresh := range []bool{false, true} {
		t.Run(fmt.Sprintf("failed_refresh=%t", failedRefresh), func(t *testing.T) {
			var grants, refreshes, requests atomic.Int32
			client := syntheticClient(t, 0, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case tokenPath:
					if grants.Add(1) == 1 {
						fmt.Fprint(w, `{"success":true,"result":{"access_token":"first","refresh_token":"a+b","expire_time":"59"}}`)
						return
					}
					fmt.Fprint(w, fakeTokenOK)
				case tokenPath + "/a+b":
					refreshes.Add(1)
					if r.Header.Get("access_token") != "" {
						t.Error("access token sent on refresh")
					}
					if failedRefresh {
						fmt.Fprint(w, `{"success":false,"code":1011}`)
						return
					}
					fmt.Fprint(w, `{"success":true,"result":{"access_token":"refreshed"}}`)
				default:
					switch call := requests.Add(1); call {
					case 1:
						if r.Header.Get("access_token") != "first" {
							t.Error("initial token missing")
						}
					case 2:
						want := "refreshed"
						if failedRefresh {
							want = fakeToken
						}
						if r.Header.Get("access_token") != want {
							t.Error("renewed token missing")
						}
						fmt.Fprint(w, `{"success":false,"code":"1400","msg":"sensitive"}`)
						return
					case 3:
						if r.Header.Get("access_token") != fakeToken {
							t.Error("replacement token missing")
						}
					}
					fmt.Fprint(w, `{"success":true,"result":null}`)
				}
			})
			for range 2 {
				result, err := client.Do(context.Background(), "GET", "/devices", nil, nil)
				if err != nil || string(result) != "null" {
					t.Fatalf("result = %s, error = %v", result, err)
				}
			}
			wantGrants := int32(2)
			if failedRefresh {
				wantGrants++
			}
			if grants.Load() != wantGrants || refreshes.Load() != 1 || requests.Load() != 3 {
				t.Fatalf("grants = %d, refreshes = %d, requests = %d", grants.Load(), refreshes.Load(), requests.Load())
			}
		})
	}
}

func TestCloudClientRetriesBusinessRejection(t *testing.T) {
	var requests atomic.Int32
	client := syntheticClient(t, 3*time.Second, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == tokenPath {
			fmt.Fprint(w, fakeTokenOK)
			return
		}
		if requests.Add(1) == 1 {
			fmt.Fprint(w, `{"success":false,"code":1111}`)
			return
		}
		fmt.Fprint(w, `{"success":true}`)
	})
	result, err := client.Do(context.Background(), "POST", "/devices", nil, nil)
	if err != nil || result != nil || requests.Load() != 2 {
		t.Fatalf("result = %s, error = %v, API calls = %d", result, err, requests.Load())
	}
}

func TestCloudClientTimeout(t *testing.T) {
	for _, stage := range []string{"token headers", "API body"} {
		t.Run(stage, func(t *testing.T) {
			client := syntheticClient(t, 150*time.Millisecond, func(w http.ResponseWriter, r *http.Request) {
				if stage == "API body" && r.URL.Path == tokenPath {
					fmt.Fprint(w, fakeTokenOK)
					return
				}
				if stage == "API body" {
					fmt.Fprint(w, `{"success":true,"result":`)
					w.(http.Flusher).Flush()
				}
				select {
				case <-r.Context().Done():
				case <-time.After(5 * time.Second):
				}
			})
			if _, err := client.Do(context.Background(), "GET", "/devices", nil, nil); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("error = %v, want deadline exceeded", err)
			}
		})
	}
}

func TestCloudClientDeniesRedirects(t *testing.T) {
	for _, stage := range []string{"token", "API"} {
		t.Run(stage, func(t *testing.T) {
			var followed atomic.Bool
			client := syntheticClient(t, 0, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/destination" {
					followed.Store(true)
					t.Error("redirected request reached destination")
				}
				if r.URL.Path == tokenPath && stage == "API" {
					fmt.Fprint(w, fakeTokenOK)
					return
				}
				w.Header().Set("Location", "/destination?query-secret")
				w.WriteHeader(http.StatusTemporaryRedirect)
			})
			if _, err := client.Do(context.Background(), "POST", "/devices", nil, "synthetic-body"); !errors.Is(err, ErrRedirect) || followed.Load() {
				t.Fatalf("error = %v; followed = %t", err, followed.Load())
			}
		})
	}
}

func TestCloudClientResponseSize(t *testing.T) {
	const envelope = `{"success":true,"result":true}`
	for _, mode := range []string{"at limit", "declared oversize", "chunked oversize"} {
		t.Run(mode, func(t *testing.T) {
			client := syntheticClient(t, 0, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == tokenPath {
					fmt.Fprint(w, fakeTokenOK)
					return
				}
				length := maxResponseBytes
				if mode != "at limit" {
					length++
				}
				if mode == "chunked oversize" {
					w.(http.Flusher).Flush()
				} else {
					w.Header().Set("Content-Length", fmt.Sprint(length))
				}
				fmt.Fprint(w, envelope, strings.Repeat(" ", length-len(envelope)))
			})
			result, err := client.Do(context.Background(), "GET", "/devices", nil, nil)
			if mode == "at limit" {
				if err != nil || string(result) != "true" {
					t.Fatalf("result = %s, error = %v", result, err)
				}
			} else if !errors.Is(err, ErrResponseTooLarge) {
				t.Fatalf("error = %v, want response too large", err)
			}
		})
	}
}

func TestCloudClientRedactsErrors(t *testing.T) {
	for _, fixture := range []struct {
		name, body string
		status     int
	}{
		{"business", `{"success":false,"code":1106,"msg":"remote-secret","t":"remote-secret","result":"remote-secret"}`, 200},
		{"malformed", `not JSON: remote-secret`, 200},
		{"HTTP", `remote-secret`, 503},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			client := syntheticClient(t, 0, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == tokenPath {
					fmt.Fprint(w, fakeTokenOK)
					return
				}
				w.WriteHeader(fixture.status)
				fmt.Fprint(w, fixture.body)
			})
			_, err := client.Do(context.Background(), "POST", "/path-secret", map[string]any{"p": "query-secret"}, "body-secret")
			assertRedacted(t, err)
			var api *APIError
			var status *StatusError
			switch fixture.name {
			case "business":
				if !errors.As(err, &api) || api.Code != 1106 {
					t.Fatalf("expected API code 1106, got %v", err)
				}
			case "HTTP":
				if !errors.As(err, &status) || status.StatusCode != 503 {
					t.Fatalf("expected HTTP status 503, got %v", err)
				}
			case "malformed":
				if !errors.Is(err, ErrInvalidResponse) {
					t.Fatalf("expected invalid response, got %v", err)
				}
			}
		})
	}
	client := syntheticClient(t, 0, func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, fakeTokenOK)
	})
	original := client.transport
	var calls int
	client.transport = testRoundTripper(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == tokenPath {
			return original.RoundTrip(r)
		}
		calls++
		return nil, fmt.Errorf("remote-secret: %s %s %s", r.URL, r.Header.Get("access_token"), r.Header.Get("client_id"))
	})
	_, err := client.Do(context.Background(), "POST", "/path-secret", nil, nil)
	assertRedacted(t, err)
	if !errors.Is(err, ErrTransport) || calls != 1 {
		t.Fatalf("error = %v, mutation transport calls = %d", err, calls)
	}
}

func assertRedacted(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("expected an error")
	}
	for err != nil {
		for _, secret := range []string{"remote-secret", "path-secret", "query-secret", "body-secret", fakeAccessID, fakeSecret, fakeToken} {
			if strings.Contains(err.Error(), secret) {
				t.Errorf("error leaked fixture data: %v", err)
			}
		}
		err = errors.Unwrap(err)
	}
}
