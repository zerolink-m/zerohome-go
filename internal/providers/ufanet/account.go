package ufanet

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// The pin exposes SDK object fields, not the SDK's HTTP protocol. These are
// fixed synthetic origins for one already-authorized account's fixture table.
const (
	CameraFixtureOrigin    = "https://ucams.fixture.ufanet.ru"
	SmartHomeFixtureOrigin = "https://smarthome.fixture.ufanet.ru"
	maxCatalogPages        = 10000
	maxCatalogItems        = 50000
	maxCatalogPageBytes    = 1 << 20
	maxCatalogBytes        = 16 << 20
	catalogTimeout         = 20 * time.Second
)

var (
	ErrAccountConfig       = errors.New("ufanet: account fixture required")
	ErrAccountUnauthorized = errors.New("ufanet: account authorization required")
	ErrCatalogUnavailable  = errors.New("ufanet: catalog unavailable")
	ErrCatalogRedirect     = errors.New("ufanet: catalog redirect denied")
	ErrCatalogLimit        = errors.New("ufanet: catalog limit exceeded")
	ErrInvalidCatalog      = errors.New("ufanet: invalid catalog")
)

// ResourceLister keeps the two catalogs independent: a failed read is not an
// authenticated empty list. No method accepts an arbitrary URL or account ID.
type ResourceLister interface {
	ListCameras(context.Context) ([]Resource, error)
	ListSKUDs(context.Context) ([]Resource, error)
}

// Resource deliberately excludes SDK server, stream token and session fields.
type Resource struct {
	ResourceType string          `json:"resource_type"`
	ExternalID   string          `json:"external_id"`
	Name         string          `json:"name"`
	Capabilities map[string]bool `json:"capabilities"`
	Attributes   map[string]any  `json:"attributes"`
}

type AccountClient struct{ transport http.RoundTripper }

var _ ResourceLister = (*AccountClient)(nil)

// NewAccountClient only accepts in-memory fixtures, never a network fallback.
func NewAccountClient(t *FixtureTransport) (*AccountClient, error) {
	if t == nil || t.responses == nil {
		return nil, ErrAccountConfig
	}
	return &AccountClient{transport: t}, nil
}

// read uses the same bounded single-exchange GET as the media client. Only
// package constants and locally generated page numbers reach this method.
func (c *AccountClient) read(ctx context.Context, origin, path string, limit int64, dst any) (int64, error) {
	if c == nil || c.transport == nil {
		return 0, ErrAccountConfig
	}
	client := Client{host: strings.TrimPrefix(origin, "https://"), transport: c.transport}
	data, _, err := client.fetch(ctx, origin+path, limit)
	switch err {
	case nil:
	case context.Canceled, context.DeadlineExceeded:
		return 0, err
	case ErrMediaRedirect:
		return 0, ErrCatalogRedirect
	case ErrMediaTooLarge:
		return 0, ErrCatalogLimit
	default:
		return 0, ErrCatalogUnavailable
	}
	if !utf8.Valid(data) || json.Unmarshal(data, dst) != nil {
		return 0, ErrInvalidCatalog
	}
	return int64(len(data)), ctx.Err()
}

func resourceName(id string, choices ...string) string {
	name := id
	for _, s := range choices {
		if s != "" {
			name = s
			break
		}
	}
	if utf8.RuneCountInString(name) > 255 {
		return string([]rune(name)[:255])
	}
	return name
}

func addID(seen map[string]bool, id string) bool {
	if strings.TrimSpace(id) == "" || seen[id] || strings.ContainsRune(id, utf8.RuneError) {
		return false
	}
	seen[id] = true
	return true
}

type cameraPage struct {
	Authenticated  *bool
	Current, Pages int
	Count          *int
	Results        []struct {
		Number, Title, Address string
		Permission             any
	}
}

// ListCameras reads GET /cameras?page=N. Ignore any provider-supplied links.
func (c *AccountClient) ListCameras(ctx context.Context) ([]Resource, error) {
	if ctx == nil {
		return nil, ErrAccountConfig
	}
	ctx, cancel := context.WithTimeout(ctx, catalogTimeout)
	defer cancel()
	remaining := int64(maxCatalogBytes)
	seen := make(map[string]bool)
	out := []Resource{}
	var pages, count int
	for n := 1; ; n++ {
		var p cameraPage
		size, err := c.read(ctx, CameraFixtureOrigin, "/cameras?page="+strconv.Itoa(n), min(remaining, maxCatalogPageBytes), &p)
		if err != nil {
			return nil, err
		}
		remaining -= size
		if p.Authenticated != nil && !*p.Authenticated {
			return nil, ErrAccountUnauthorized
		}
		if p.Current != n || p.Pages < n || p.Count == nil || p.Results == nil || *p.Count < 0 {
			return nil, ErrInvalidCatalog
		}
		if p.Pages > maxCatalogPages || *p.Count > maxCatalogItems {
			return nil, ErrCatalogLimit
		}
		if n == 1 {
			pages, count = p.Pages, *p.Count
		}
		if pages != p.Pages || count != *p.Count || len(out)+len(p.Results) > count || (n < pages && len(p.Results) == 0) {
			return nil, ErrInvalidCatalog
		}
		for _, cam := range p.Results {
			if !addID(seen, cam.Number) {
				return nil, ErrInvalidCatalog
			}
			switch cam.Permission.(type) {
			case nil, string, bool, float64:
			default:
				return nil, ErrInvalidCatalog
			}
			out = append(out, Resource{
				ResourceType: "camera", ExternalID: cam.Number,
				Name:         resourceName(cam.Number, cam.Title, cam.Address),
				Capabilities: map[string]bool{},
				Attributes:   map[string]any{"address": cam.Address, "permission": cam.Permission},
			})
		}
		if n == pages {
			if len(out) != count {
				return nil, ErrInvalidCatalog
			}
			return out, nil
		}
	}
}

// ListSKUDs reads GET /skuds. The fixture envelope includes the SDK's
// post-read authentication check; even an empty list needs that confirmation.
func (c *AccountClient) ListSKUDs(ctx context.Context) ([]Resource, error) {
	var catalog struct {
		Authenticated bool
		Results       []struct {
			ID, Address string
			Shared      *bool
			HasCamera   *bool `json:"has_camera"`
		}
	}
	if ctx == nil {
		return nil, ErrAccountConfig
	}
	if _, err := c.read(ctx, SmartHomeFixtureOrigin, "/skuds", maxCatalogPageBytes, &catalog); err != nil {
		return nil, err
	}
	if !catalog.Authenticated {
		return nil, ErrAccountUnauthorized
	}
	if catalog.Results == nil {
		return nil, ErrInvalidCatalog
	}
	if len(catalog.Results) > maxCatalogItems {
		return nil, ErrCatalogLimit
	}
	seen := make(map[string]bool)
	out := make([]Resource, 0, len(catalog.Results))
	for _, item := range catalog.Results {
		if !addID(seen, item.ID) || item.Shared == nil || item.HasCamera == nil {
			return nil, ErrInvalidCatalog
		}
		out = append(out, Resource{
			ResourceType: "skud", ExternalID: item.ID,
			Name:         resourceName(item.ID, item.Address),
			Capabilities: map[string]bool{"open": *item.Shared},
			Attributes:   map[string]any{"address": item.Address, "has_camera": *item.HasCamera},
		})
	}
	return out, nil
}
