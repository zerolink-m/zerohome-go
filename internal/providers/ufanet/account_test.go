package ufanet

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
)

const firstCameraURL = CameraFixtureOrigin + "/cameras?page=1"
const secondCameraURL = CameraFixtureOrigin + "/cameras?page=2"
const skudURL = SmartHomeFixtureOrigin + "/skuds"

func accountFixture(t *testing.T, fixtures map[string]FixtureResponse) *AccountClient {
	t.Helper()
	transport, err := NewFixtureTransport(fixtures)
	if err != nil {
		t.Fatal(err)
	}
	c, err := NewAccountClient(transport)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestAccountResources(t *testing.T) {
	title := strings.Repeat("Я", 256)
	c := accountFixture(t, map[string]FixtureResponse{
		firstCameraURL:  {Body: `{"current":1,"pages":2,"count":3,"next":"https://invalid.example/secret","results":[{"number":"001","title":"` + title + `","address":"Street","permission":"view","token_l":"secret"}]}`},
		secondCameraURL: {Body: `{"current":2,"pages":2,"count":3,"results":[{"number":"002","address":"Hall","server":{"domain":"secret"}},{"number":"003","token_r":"secret"}]}`},
		skudURL:         {Body: `{"authenticated":true,"results":[{"id":"001","address":"Gate","shared":true,"has_camera":false,"password":"secret"},{"id":"002","shared":false,"has_camera":true}]}`},
	})
	cameras, err := c.ListCameras(context.Background())
	if err != nil || len(cameras) != 3 {
		t.Fatalf("camera list: %v", err)
	}
	a := cameras[0]
	if a.ResourceType != "camera" || a.ExternalID != "001" || a.Name != strings.Repeat("Я", 255) || len(a.Capabilities) != 0 || a.Attributes["address"] != "Street" || a.Attributes["permission"] != "view" || cameras[1].Name != "Hall" || cameras[2].Name != "003" {
		t.Fatal("incorrect camera mapping")
	}
	items, err := c.ListSKUDs(context.Background())
	if err != nil || len(items) != 2 || items[0].ResourceType != "skud" || items[0].Name != "Gate" || !items[0].Capabilities["open"] || items[0].Attributes["has_camera"] != false || items[1].Name != "002" || items[1].Capabilities["open"] {
		t.Fatalf("incorrect SKUD mapping: %v", err)
	}
	data, err := json.Marshal([][]Resource{cameras, items})
	if err != nil || strings.Contains(string(data), "secret") {
		t.Fatal("unexpected resource fields")
	}
}

func TestCameraCatalogFailures(t *testing.T) {
	const page1 = `{"current":1,"pages":2,"count":2,"results":[{"number":"a"}]}`
	for _, tc := range []struct {
		first, second string
		want          error
	}{
		{`{"current":1,"pages":10001,"count":1,"results":[]}`, "", ErrCatalogLimit},
		{`{"current":1,"pages":1,"count":50001,"results":[]}`, "", ErrCatalogLimit},
		{strings.Repeat("x", maxCatalogPageBytes+1), "", ErrCatalogLimit},
		{`{"current":1,"pages":1,"results":[]}`, "", ErrInvalidCatalog},
		{`{"current":1,"pages":1,"count":0,"results":null}`, "", ErrInvalidCatalog},
		{`{"current":1,"pages":2,"count":1,"results":[]}`, "", ErrInvalidCatalog},
		{`{"current":1,"pages":1,"count":1,"results":[{}]}`, "", ErrInvalidCatalog},
		{`{"current":1,"pages":1,"count":1,"results":[{"number":"a","permission":{"token":"secret"}}]}`, "", ErrInvalidCatalog},
		{page1, `{"authenticated":false}`, ErrAccountUnauthorized},
		{page1, page1, ErrInvalidCatalog},
		{page1, `{"current":2,"pages":2,"count":2,"results":[{"number":"a"}]}`, ErrInvalidCatalog},
		{page1, `{"current":2,"pages":2,"count":2,"results":[]}`, ErrInvalidCatalog},
		{page1, `{"current":2,"pages":2,"count":1,"results":[]}`, ErrInvalidCatalog},
		{page1, `{"current":2,"pages":3,"count":2,"results":[]}`, ErrInvalidCatalog},
		{page1, `secret`, ErrInvalidCatalog},
	} {
		c := accountFixture(t, map[string]FixtureResponse{firstCameraURL: {Body: tc.first}, secondCameraURL: {Body: tc.second}})
		if got, err := c.ListCameras(context.Background()); got != nil || err != tc.want {
			t.Errorf("got %v, want %v and no resources", err, tc.want)
		}
	}
}

func TestIndependentCatalogs(t *testing.T) {
	for _, tc := range []struct {
		body string
		want error
	}{
		{`{"authenticated":true,"results":[]}`, nil},
		{`{"authenticated":false,"results":[]}`, ErrAccountUnauthorized},
		{`{"results":[]}`, ErrAccountUnauthorized},
		{`{"authenticated":true,"results":[{"id":"a","shared":true,"has_camera":false},{"id":"a","shared":false,"has_camera":false}]}`, ErrInvalidCatalog},
		{`{"authenticated":true,"results":[{"id":"a"}]}`, ErrInvalidCatalog},
	} {
		c := accountFixture(t, map[string]FixtureResponse{skudURL: {Body: tc.body}, firstCameraURL: {Body: `{"current":1,"pages":1,"count":0,"results":[]}`}})
		if items, err := c.ListSKUDs(context.Background()); err != tc.want || (items == nil) != (err != nil) {
			t.Errorf("SKUDs: %v", err)
		}
		if items, err := c.ListCameras(context.Background()); err != nil || items == nil || len(items) != 0 {
			t.Errorf("empty camera catalog: %v", err)
		}
	}
}

func TestAccountRequestBoundary(t *testing.T) {
	if _, err := NewAccountClient(nil); err != ErrAccountConfig {
		t.Fatal(err)
	}
	calls := 0
	c := AccountClient{transport: mediaRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls++
		if r.Method != "GET" || r.URL.String() != "https://ucams.fixture.ufanet.ru/cameras?page=1" || len(r.Header) != 0 {
			t.Fatal("unexpected request")
		}
		if _, ok := r.Context().Deadline(); !ok {
			t.Fatal("missing deadline")
		}
		if calls == 1 {
			return &http.Response{StatusCode: 307, Header: http.Header{"Location": []string{"https://invalid.example/secret"}}}, nil
		}
		return nil, errors.New("secret")
	})}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.ListCameras(ctx); err != context.Canceled {
		t.Fatal(err)
	}
	for _, want := range []error{ErrCatalogRedirect, ErrCatalogUnavailable} {
		if _, err := c.ListCameras(context.Background()); err != want {
			t.Errorf("want %v", want)
		}
	}
	if calls != 2 {
		t.Fatal("unexpected request count")
	}
}
