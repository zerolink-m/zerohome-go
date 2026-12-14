package httpapi

import (
	"encoding/json"
	"html"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

func TestPublicDocuments(t *testing.T) {
	for _, mode := range []string{"base", "sessions", "accounts"} {
		t.Run(mode, func(t *testing.T) {
			newHandler := func() http.Handler {
				var h http.Handler
				var err error
				switch mode {
				case "base":
					h, err = New("private-version")
				case "sessions":
					h, err = NewWithSessions("private-version", &stubAccounts{})
				case "accounts":
					h, err = NewWithAccounts("private-version", &stubAccounts{}, AuthConfig{LegacySessionSecret: testSecret, ShareSecret: "private-share"})
				}
				if err != nil {
					t.Fatal(err)
				}
				return h
			}
			h := newHandler()
			fetch := func(h http.Handler, path, host, mime string) string {
				r := httptest.NewRequest("GET", path, nil)
				r.Host = host
				r.Header.Set("Authorization", "Bearer private-token")
				w := httptest.NewRecorder()
				h.ServeHTTP(w, r)
				if w.Code != 200 || w.Header().Get("Content-Type") != mime || w.Header().Get("Cursed-Request-Id") == "" {
					t.Fatalf("%s: %d %v", path, w.Code, w.Header())
				}
				if path == "/v1/docs" && (!strings.Contains(w.Header().Get("Content-Security-Policy"), "default-src 'none'") || w.Header().Get("Referrer-Policy") != "no-referrer") {
					t.Fatal("missing offline documentation policy")
				}
				body := w.Body.String()
				for _, bad := range []string{host, testSecret, "private-", "opaque-token", "new-refresh", "logout", "/v1/sessions", "/v1/stats", "supported_streams"} {
					if strings.Contains(body, bad) {
						t.Errorf("%s leaked %q", path, bad)
					}
				}
				if !strings.Contains(body, "Partial coverage") {
					t.Errorf("missing coverage notice: %s", path)
				}
				return body
			}
			docs := map[string]string{}
			for path, mime := range map[string]string{"/v1/docs": "text/html; charset=utf-8", "/v1/openapi.json": "application/json", "/v1/cursedapi.md": "text/markdown; charset=utf-8"} {
				docs[path] = fetch(h, path, "untrusted.invalid", mime)
				if docs[path] != fetch(newHandler(), path, "other.invalid", mime) {
					t.Errorf("unstable %s", path)
				}
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest("POST", path, nil))
				if w.Code != 405 || w.Header().Get("Allow") != "GET" {
					t.Errorf("POST %s: %d", path, w.Code)
				}
			}
			var doc struct {
				OpenAPI string
				Paths   map[string]map[string]object
			}
			if err := json.Unmarshal([]byte(docs["/v1/openapi.json"]), &doc); err != nil || doc.OpenAPI != "3.1.0" {
				t.Fatalf("invalid document: %v", err)
			}
			md := docs["/v1/cursedapi.md"]
			page := docs["/v1/docs"]
			if !strings.Contains(page, html.EscapeString(md)) || strings.Contains(page, "<script") || !strings.Contains(page, `href="/v1/openapi.json"`) {
				t.Fatal("HTML must show escaped public documentation and link to local OpenAPI")
			}
			want := map[string]string{"/v1/health": "GET", "/v1/version": "GET", "/v1/config": "GET", "/v1/config/time": "GET", "/v1/config/frontend": "GET"}
			if mode == "accounts" {
				want["/v1/auth/login"], want["/v1/auth/register"] = "POST", "POST"
			} else if strings.Contains(md, "/v1/auth/") || strings.Contains(docs["/v1/openapi.json"], "password") {
				t.Error("unregistered account contract")
			}
			if len(doc.Paths) != len(want) || strings.Count(md, "## `") != len(want) {
				t.Fatal("unexpected operation count")
			}
			for path, method := range want {
				op := doc.Paths[path][strings.ToLower(method)]
				if len(doc.Paths[path]) != 1 || op == nil || !strings.Contains(md, "`"+method+" "+path+"`") {
					t.Fatalf("missing or extra method for %s", path)
				}
				checkPublicOperation(t, h, path, method, op)
			}
		})
	}
}

// Compare every variant against the independently served discovery endpoint.
func checkPublicOperation(t *testing.T, h http.Handler, path, method string, op object) {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", serviceSchemaPrefix+path, nil))
	var wire struct {
		Data struct {
			Schema struct{ Methods map[string]publicContract }
		}
	}
	if err := json.Unmarshal(w.Body.Bytes(), &wire); err != nil || w.Code != 200 {
		t.Fatalf("%s discovery: %d %v", path, w.Code, err)
	}
	contract := wire.Data.Schema.Methods[method]
	if contract.Summary != op["summary"] || len(contract.Responses) == 0 {
		t.Fatalf("%s summary or responses missing", path)
	}
	schema := func(body any) object {
		return body.(object)["content"].(object)["application/json"].(object)["schema"].(object)
	}
	if r := contract.Request; r != nil {
		if op["requestBody"].(object)["required"] != true || !reflect.DeepEqual(schema(op["requestBody"]), r.Schema) {
			t.Errorf("%s body mismatch", path)
		}
	} else if op["requestBody"] != nil {
		t.Errorf("unexpected body for %s", path)
	}
	params, _ := op["parameters"].([]any)
	if len(params) != len(contract.Query) {
		t.Fatalf("%s parameters", path)
	}
	for _, raw := range params {
		p := raw.(object)
		q := contract.Query[p["name"].(string)]
		if p["in"] != "query" || p["required"] != q.Required || !reflect.DeepEqual(p["schema"], q.Schema) {
			t.Errorf("%s query mismatch", path)
		}
	}
	responses := op["responses"].(object)
	for status, variants := range contract.Responses {
		got := schema(responses[status])
		bodies := []any{got}
		if len(variants) > 1 {
			bodies = got["oneOf"].([]any)
		}
		if len(bodies) != len(variants) {
			t.Fatalf("%s %s variant count", path, status)
		}
		for i, v := range variants {
			if got["$schema"] != v.Schema["$schema"] {
				t.Errorf("%s %s dialect mismatch", path, status)
			}
			if len(variants) > 1 {
				delete(v.Schema, "$schema")
			}
			if !reflect.DeepEqual(bodies[i], v.Schema) {
				t.Errorf("%s %s schema mismatch for %s", path, status, v.Code)
			}
		}
	}
}
