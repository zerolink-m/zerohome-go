package tuya

import (
	"math"
	"reflect"
	"strings"
	"testing"
)

func fixture(method, path string) Request {
	return Request{Method: method, Path: path, AccessID: "fixture-id", AccessSecret: "fixture-secret-é",
		TimestampMS: "1700000000123", Nonce: "fixture-nonce"}
}

// Signatures and serialized bodies are goldens from the pinned Python
// _build_signature and _serialize_body. Wire query goldens come from
// urlencode(_query_for_httpx(...)), as in pinned HTTPX 0.28.1 QueryParams.
func TestPinnedTokenEndpoint(t *testing.T) {
	in := fixture("get", "/v1.0/token")
	in.TokenEndpoint = true
	in.AccessToken = "fixture-ignored"
	in.Query = map[string]any{"grant_type": 1}
	got, err := SignRequest(in)
	if err != nil {
		t.Fatal(err)
	}
	want := SignedRequest{
		Method: "GET", Target: "/v1.0/token?grant_type=1", CanonicalTarget: "/v1.0/token?grant_type=1",
		Headers: map[string]string{
			"client_id": "fixture-id", "sign": "151401E60E8C0F92531248B3C5968E3210653F72291F16700A6630D5377C5673",
			"sign_method": "HMAC-SHA256", "t": "1700000000123", "nonce": "fixture-nonce", "lang": "en",
			"Signature-Headers": "", "Content-Type": "application/json;charset=utf-8",
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("token request = %#v; want %#v", got, want)
	}
}

func TestPinnedAuthenticatedRequest(t *testing.T) {
	in := fixture("pOsT", "/fixture/%2F")
	in.AccessToken = "fixture-token"
	in.Language = "fixture-lang"
	in.Query = map[string]any{
		"z": []any{"a b+&%=/?:é~!*", true, nil, false, ""}, "space key": "x y", "omit": nil,
		"empty": []string{}, "flag": false, "A": true, "é": -3,
	}
	in.Body = Object{
		{"z", "<>&é  \x01"},
		{"a", []any{nil, false, 1.0, 1e-5, 1e15, 1e16, math.Copysign(0, -1)}},
	}
	in.SignedHeaders = []Header{{"X-Z", "  exact  "}, {"x-a", "two:parts"}}
	got, err := SignRequest(in)
	if err != nil {
		t.Fatal(err)
	}
	want := SignedRequest{
		Method:          "POST",
		Target:          "/fixture/%2F?A=true&flag=false&space+key=x+y&z=a+b%2B%26%25%3D%2F%3F%3A%C3%A9~%21%2A&z=True&z=None&z=False&z=&%C3%A9=-3",
		CanonicalTarget: "/fixture/%2F?A=true&flag=false&space key=x y&z=a b+&%=/?:é~!*&z=True&z=None&z=False&z=&é=-3",
		Body:            []byte("{\"z\":\"<>&é  \\u0001\",\"a\":[null,false,1.0,1e-05,1000000000000000.0,1e+16,-0.0]}"),
		Headers: map[string]string{
			"client_id": "fixture-id", "sign": "296531E0AE32427380CCBFFF5CBE7AEA2F42649EA373958865DAEEAD2AFEAA5E",
			"sign_method": "HMAC-SHA256", "t": "1700000000123", "nonce": "fixture-nonce", "lang": "fixture-lang",
			"Signature-Headers": "X-Z:x-a", "Content-Type": "application/json;charset=utf-8", "access_token": "fixture-token",
			"X-Z": "  exact  ", "x-a": "two:parts",
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("authenticated request = %#v (body %q); want %#v (body %q)", got, got.Body, want, want.Body)
	}
}

func TestPinnedRawBodyAndOmittedNonce(t *testing.T) {
	in := fixture("put", "/fixture/raw")
	in.Nonce = ""
	in.Query = map[string]any{"skip": nil, "empty": []any(nil)}
	body := []byte("{ \"x\" : 1 }\n")
	in.Body = body
	for _, tc := range []struct{ token, sign string }{
		{"", "39C1DFA5B355BEAF344A021CBE1CD63B56B3440575BAACF8CDCFDAE2F9FF240B"},
		{"fixture-token", "CF00AAB5F00535B9E60DC15E0F8386093553A6D6BC96B2F0B450583D58A1F843"},
	} {
		in.AccessToken = tc.token
		got, err := SignRequest(in)
		if err != nil {
			t.Fatal(err)
		}
		if got.Target != in.Path || got.CanonicalTarget != in.Path || string(got.Body) != string(body) {
			t.Fatalf("changed raw body or added an empty query: %#v", got)
		}
		token, hasToken := got.Headers["access_token"]
		if got.Headers["sign"] != tc.sign || hasToken != (tc.token != "") || token != tc.token {
			t.Errorf("wrong signature or access_token: %#v", got.Headers)
		}
		if nonce, ok := got.Headers["nonce"]; nonce != "" || !ok {
			t.Errorf("expected explicit empty nonce header: %#v", got.Headers)
		}
		got.Body[0] = '!'
		if body[0] != '{' {
			t.Fatal("result body aliases input")
		}
	}
}

func TestRejectInvalidSigningInputs(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*Request)
	}{
		{"method injection", func(in *Request) { in.Method = "GET\nPOST" }},
		{"absolute URL", func(in *Request) { in.Path = "https://example.invalid/path" }},
		{"authority", func(in *Request) { in.Path = "//example.invalid/path" }},
		{"query in path", func(in *Request) { in.Path = "/path?x=1" }},
		{"fragment in path", func(in *Request) { in.Path = "/path#x" }},
		{"malformed escape", func(in *Request) { in.Path = "/path%" }},
		{"path limit", func(in *Request) { in.Path = "/" + strings.Repeat("x", maxPathBytes) }},
		{"secret limit", func(in *Request) { in.AccessSecret = strings.Repeat("x", maxFieldBytes+1) }},
		{"timestamp", func(in *Request) { in.TimestampMS = "bad" }},
		{"header injection", func(in *Request) { in.SignedHeaders = []Header{{"X-A", "fixture-sensitive\r\nInjected: yes"}} }},
		{"duplicate header", func(in *Request) { in.SignedHeaders = []Header{{"X-A", "1"}, {"x-a", "2"}} }},
		{"reserved header", func(in *Request) { in.SignedHeaders = []Header{{"sIgN", "fixture-sensitive"}} }},
		{"header count", func(in *Request) { in.SignedHeaders = make([]Header, maxSignedHeader+1) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := fixture("GET", "/fixture")
			tc.edit(&in)
			got, err := SignRequest(in)
			if err == nil || strings.Contains(err.Error(), "fixture-sensitive") || !reflect.DeepEqual(got, SignedRequest{}) {
				t.Fatalf("expected safe error and no partial request, got %#v, %v", got, err)
			}
		})
	}
}

func TestQueryBoundsAndTypes(t *testing.T) {
	if raw, wire, err := CanonicalizeQuery(map[string]any{"k": []string{"z", "a", ""}}); err != nil || raw != "k=z&k=a&k=" || wire != raw {
		t.Fatalf("repeated strings: %q, %q, %v", raw, wire, err)
	}
	if raw, _, err := CanonicalizeQuery(map[string]any{"k": strings.Repeat("x", maxQueryBytes-2)}); err != nil || len(raw) != maxQueryBytes {
		t.Fatalf("query at byte limit: %d bytes, %v", len(raw), err)
	}
	tooManyKeys := make(map[string]any)
	for i := 0; i <= maxQueryKeys; i++ {
		tooManyKeys[strings.Repeat("k", i)] = nil
	}
	for _, q := range []map[string]any{
		tooManyKeys,
		{"k": make([]any, maxQueryPairs+1)},
		{"k": strings.Repeat("x", maxQueryBytes-1)},
		{"k": []any{1, []any{2}}},
		{"k": "bad\nvalue"},
		{"\xff": "invalid UTF-8 key"},
	} {
		if raw, wire, err := CanonicalizeQuery(q); err == nil || raw != "" || wire != "" {
			t.Fatal("invalid query accepted or partial query returned")
		}
	}
}

func TestBodyBoundsAndTypes(t *testing.T) {
	got, err := SerializeBody(Object{{"empty", Object{}}, {"list", []any{}}, {"text", "\b\f\n\r\t\"\\\x00"}, {"strings", []string{"yes"}}})
	want := `{"empty":{},"list":[],"text":"\b\f\n\r\t\"\\\u0000","strings":["yes"]}`
	if err != nil || string(got) != want {
		t.Fatalf("body = %q, %v; want %q", got, err, want)
	}
	if got, err := SerializeBody(strings.Repeat("x", maxBodyBytes-2)); err != nil || len(got) != maxBodyBytes {
		t.Fatalf("body at byte limit: %d bytes, %v", len(got), err)
	}
	cycle := make([]any, 1)
	cycle[0] = cycle
	for _, bad := range []any{
		make([]byte, maxBodyBytes+1), strings.Repeat("\n", maxBodyBytes/2), cycle,
		make([]any, maxBodyNodes), Object{{"k", 1}, {"k", 2}}, map[string]int{"k": 1}, math.Inf(1), "\xff",
	} {
		if body, err := SerializeBody(bad); err == nil || body != nil {
			t.Fatalf("invalid body type %T accepted or partial body returned", bad)
		}
	}
}
