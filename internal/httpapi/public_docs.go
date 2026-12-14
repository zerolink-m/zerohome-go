package httpapi

import (
	"encoding/json"
	"fmt"
	"html"
	"maps"
	"net/http"
	"slices"
	"strings"
)

const coverage = "Partial coverage: selected public operations only. This is not a complete API reference."

type publicDocument struct {
	contentType string
	body        []byte
}

type publicOperation struct {
	path, method string
	shape        object
}

// Decode the same wire contract for embedded service schemas and Go discovery
// records. Keep JSON Schema subtrees intact, including nullable types and const.
type publicContract struct {
	Summary, Description string
	Query                map[string]struct {
		Required bool
		Schema   object
	}
	Request *struct {
		Required    bool
		ContentType string `json:"content_type"`
		Schema      object `json:"body_schema"`
	}
	Responses map[string][]struct {
		Code, Description string
		ContentType       string `json:"content_type"`
		Schema            object `json:"body_schema"`
	}
}

func (op publicOperation) contract() (publicContract, error) {
	var contract publicContract
	if raw := serviceSchema(op.path); raw != nil {
		var doc struct {
			Schema struct{ Methods map[string]publicContract }
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			return contract, err
		}
		contract = doc.Schema.Methods[op.method]
	} else {
		raw, err := json.Marshal(op.shape)
		if err != nil {
			return contract, err
		}
		if err := json.Unmarshal(raw, &contract); err != nil {
			return contract, err
		}
	}
	if len(contract.Responses) == 0 {
		return contract, fmt.Errorf("missing public contract for %s %s", op.method, op.path)
	}
	for status, variants := range contract.Responses {
		if len(variants) == 0 {
			return contract, fmt.Errorf("empty response contract for %s: %s", op.path, status)
		}
		for _, v := range variants {
			if v.ContentType != "application/json" || v.Schema == nil {
				return contract, fmt.Errorf("missing JSON response schema for %s: %s", op.path, status)
			}
		}
	}
	return contract, nil
}

// Only ordinary constructors finalize the documents, after all actions have
// registered. Neither renderer has access to requests, accounts or settings.
func ordinaryServer(s *server, err error) (http.Handler, error) {
	if err != nil {
		return nil, err
	}
	paths := object{}
	var md strings.Builder
	fmt.Fprintf(&md, "# ZeroHome %s — cursedapi %s\n\n%s\n\nResponses are JSON envelopes with `code`, `code_detail`, `metadata`, `data` and `error`. See [OpenAPI](/v1/openapi.json) for full schemas.\n", APIVersion, CursedVersion, coverage)
	for _, op := range s.publicOperations {
		contract, err := op.contract()
		if err != nil {
			return nil, err
		}
		fmt.Fprintf(&md, "\n## `%s %s`\n\n%s\n", op.method, op.path, contract.Summary)
		paths[op.path] = object{strings.ToLower(op.method): contract.render(&md)}
	}
	body, err := json.Marshal(object{
		"openapi": "3.1.0", "paths": paths,
		"info": object{"title": "ZeroHome public API", "version": APIVersion, "description": coverage},
	})
	if err != nil {
		return nil, err
	}
	// Keep the browser view self-contained: no CDN, scripts, or live API calls.
	page := `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>ZeroHome public API</title></head><body><nav><a href="/v1/openapi.json">OpenAPI 3.1</a> · <a href="/v1/cursedapi.md">Markdown</a></nav><main><pre><code>` + html.EscapeString(md.String()) + `</code></pre></main></body></html>`
	s.publicDocs = map[string]publicDocument{
		"/v1/docs":         {"text/html; charset=utf-8", []byte(page)},
		"/v1/openapi.json": {"application/json", body},
		"/v1/cursedapi.md": {"text/markdown; charset=utf-8", []byte(md.String())},
	}
	return s, nil
}

func (c publicContract) render(md *strings.Builder) object {
	responses := object{}
	op := object{"summary": c.Summary, "responses": responses}
	if c.Description != "" {
		op["description"] = c.Description
		fmt.Fprintf(md, "\n%s\n", c.Description)
	}
	if len(c.Query) > 0 {
		var params []object
		for _, name := range slices.Sorted(maps.Keys(c.Query)) {
			p := c.Query[name]
			params = append(params, object{"name": name, "in": "query", "required": p.Required, "schema": p.Schema})
			fmt.Fprintf(md, "\nQuery `%s` (required: %t): %s\n", name, p.Required, p.Schema["description"])
		}
		op["parameters"] = params
	}
	if r := c.Request; r != nil {
		op["requestBody"] = object{"required": r.Required, "content": object{r.ContentType: object{"schema": r.Schema}}}
		body, _ := json.MarshalIndent(r.Schema, "", "  ") // already decoded JSON
		fmt.Fprintf(md, "\nRequest `%s` (required: %t):\n\n```json\n%s\n```\n", r.ContentType, r.Required, body)
	}
	md.WriteString("\nResponses:\n\n")
	for _, status := range slices.Sorted(maps.Keys(c.Responses)) {
		variants := c.Responses[status]
		var schemas []object
		var descriptions []string
		for _, v := range variants {
			schemas = append(schemas, v.Schema)
			descriptions = append(descriptions, v.Code+": "+v.Description)
			fmt.Fprintf(md, "- HTTP %s, code `%s`: %s\n", status, v.Code, v.Description)
			if strings.HasPrefix(status, "2") {
				properties, _ := v.Schema["properties"].(object)
				data, _ := json.Marshal(properties["data"])
				fmt.Fprintf(md, "  - `data` schema: `%s`\n", data)
			}
		}
		// Codes are disjoint by envelope code.const, even for the same HTTP status.
		schema := schemas[0]
		if len(schemas) > 1 {
			// $schema belongs on the schema resource, not its oneOf branches.
			schema = object{"$schema": schemas[0]["$schema"], "oneOf": schemas}
			for i, branch := range schemas {
				schemas[i] = maps.Clone(branch)
				delete(schemas[i], "$schema")
			}
		}
		responses[status] = object{"description": strings.Join(descriptions, "; "),
			"content": object{variants[0].ContentType: object{"schema": schema}}}
	}
	return op
}
