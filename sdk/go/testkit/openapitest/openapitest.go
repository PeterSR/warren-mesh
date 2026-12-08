// Package openapitest is for tests that hold a handler against its OpenAPI
// document under docs/openapi: it loads the document, checks that the
// document and the handler's routes are the same set, validates the
// examples against their schemas, and sends the documented request bodies,
// broken in the ways the schema forbids, to the handler.
//
// It knows only the part of JSON Schema the documents use (type, enum,
// required, properties, additionalProperties, items, pattern, $ref, allOf,
// oneOf, and the minimum and maximum of lengths, items, properties and
// numbers). It is test support and uses only the standard library and the
// YAML module Warren already has.
//
// This package is shared by Warren and the SDK and is outside the SDK's compatibility promise; it may change in any release.
package openapitest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"go.yaml.in/yaml/v3"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
)

// Doc is a loaded OpenAPI document.
type Doc struct {
	Name string
	Root map[string]any
}

// Op is one operation of a document.
type Op struct {
	Method string // "GET", "POST"... or "CONNECT" for x-connect
	Path   string
	Item   map[string]any // the operation object
}

// Key is "METHOD /path", the form of a ServeMux pattern.
func (o Op) Key() string { return o.Method + " " + o.Path }

var methods = []string{"get", "put", "post", "delete", "patch", "head", "options"}

// Load reads docs/openapi/<name> from the nearest directory above the test
// that holds docs/openapi. A test run outside a checkout (from a module cache)
// skips, unless CI is set, then it fails: a missing document must not pass
// quietly where the documents are expected.
func Load(t testing.TB, name string) *Doc {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if fi, err := os.Stat(filepath.Join(dir, "docs", "openapi")); err == nil && fi.IsDir() {
			break
		}
		up := filepath.Dir(dir)
		if up == dir {
			if os.Getenv("CI") != "" {
				t.Fatal("openapitest: no docs/openapi above the test directory")
			}
			t.Skip("openapitest: no docs/openapi above the test directory (not a checkout)")
		}
		dir = up
	}
	b, err := os.ReadFile(filepath.Join(dir, "docs", "openapi", name))
	if err != nil {
		t.Fatal(err)
	}
	d := &Doc{Name: name}
	if err := yaml.Unmarshal(b, &d.Root); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	if v, _ := d.Root["openapi"].(string); !strings.HasPrefix(v, "3.1.") {
		t.Fatalf("%s: openapi is %q, want 3.1.x", name, v)
	}
	return d
}

func asMap(v any) map[string]any { m, _ := v.(map[string]any); return m }
func asList(v any) []any         { l, _ := v.([]any); return l }

// Ops lists the operations, sorted by path then method. An x-connect entry
// on a path item (OpenAPI 3.1 has no CONNECT) is listed as method CONNECT.
func (d *Doc) Ops() []Op {
	var ops []Op
	paths := asMap(d.Root["paths"])
	var names []string
	for p := range paths {
		names = append(names, p)
	}
	slices.Sort(names)
	for _, p := range names {
		item := asMap(paths[p])
		for _, m := range methods {
			if op := asMap(item[m]); op != nil {
				ops = append(ops, Op{Method: strings.ToUpper(m), Path: p, Item: op})
			}
		}
		if op := asMap(item["x-connect"]); op != nil {
			ops = append(ops, Op{Method: "CONNECT", Path: p, Item: op})
		}
	}
	return ops
}

// Ref resolves a "#/components/..." reference (or returns v itself).
func (d *Doc) Ref(v any) any {
	for i := 0; i < 20; i++ {
		m := asMap(v)
		ref, _ := m["$ref"].(string)
		if ref == "" {
			return v
		}
		cur := any(d.Root)
		for _, part := range strings.Split(strings.TrimPrefix(ref, "#/"), "/") {
			cur = asMap(cur)[part]
		}
		if cur == nil {
			panic("openapitest: unresolved " + ref)
		}
		v = cur
	}
	panic("openapitest: $ref loop")
}

// Schema is the schema component called name.
func (d *Doc) Schema(name string) map[string]any {
	return asMap(d.Ref(asMap(asMap(asMap(d.Root["components"])["schemas"])[name])))
}

// Body is the JSON request body of op: its schema and example. ok is false
// when the operation takes no JSON body.
func (d *Doc) Body(op Op) (schema map[string]any, example any, ok bool) {
	rb := asMap(d.Ref(op.Item["requestBody"]))
	mt := asMap(asMap(rb["content"])["application/json"])
	if mt == nil {
		return nil, nil, false
	}
	return asMap(d.Ref(mt["schema"])), mt["example"], true
}

// CheckRoutes checks that the document and patterns (ServeMux patterns, as
// from upgrade.Mux.Patterns; "/" catch-alls are ignored) are the same set of
// operations, and that a ServeMux with those patterns routes every
// documented path and method to the pattern for it (no 404, no 405).
// Operations in skip ("METHOD /path") are left out of the first check; use
// it for paths served by something that is not a ServeMux.
func CheckRoutes(t testing.TB, d *Doc, patterns []string, skip ...string) {
	t.Helper()
	want := map[string]bool{}
	for _, op := range d.Ops() {
		if !slices.Contains(skip, op.Key()) {
			want[op.Key()] = true
		}
	}
	have := map[string]bool{}
	mux := http.NewServeMux()
	for _, p := range patterns {
		if p == "/" {
			continue
		}
		have[p] = true
		mux.HandleFunc(p, func(http.ResponseWriter, *http.Request) {})
	}
	for k := range want {
		if !have[k] {
			t.Errorf("%s documents %s, which the handler does not serve", d.Name, k)
		}
	}
	for k := range have {
		if !want[k] {
			t.Errorf("the handler serves %s, which %s does not document", k, d.Name)
		}
	}
	for _, op := range d.Ops() {
		if op.Method == "CONNECT" {
			continue
		}
		path := regexp.MustCompile(`\{[^}]*\}`).ReplaceAllString(op.Path, "x")
		req := httptest.NewRequest(op.Method, path, nil)
		_, got := mux.Handler(req)
		if got != op.Key() && !slices.Contains(skip, op.Key()) {
			t.Errorf("%s: %s is routed to %q, not %q", d.Name, op.Key(), got, op.Key())
		}
	}
}

// CheckExamples validates every example of the document (request bodies and
// responses) against the schema next to it.
func CheckExamples(t testing.TB, d *Doc) {
	t.Helper()
	check := func(where string, content any) {
		for ct, mt := range asMap(content) {
			m := asMap(mt)
			if m == nil || m["example"] == nil || m["schema"] == nil {
				continue
			}
			if err := d.Validate(m["schema"], m["example"]); err != nil {
				t.Errorf("%s: %s (%s) example: %v", d.Name, where, ct, err)
			}
		}
	}
	for _, op := range d.Ops() {
		rb := asMap(d.Ref(op.Item["requestBody"]))
		check(op.Key()+" request", rb["content"])
		for status, r := range asMap(op.Item["responses"]) {
			check(fmt.Sprintf("%s %v response", op.Key(), status), asMap(d.Ref(r))["content"])
		}
	}
	for name, r := range asMap(asMap(d.Root["components"])["responses"]) {
		check("response "+name, asMap(r)["content"])
	}
}

// Validate checks v (decoded JSON or YAML) against schema.
func (d *Doc) Validate(schema any, v any) error { return d.validate("$", schema, normalize(v)) }

// normalize turns YAML decoding (int, map[string]any) into what encoding/json
// gives (float64, map[string]any), by a round trip.
func normalize(v any) any {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	var out any
	if err := json.Unmarshal(b, &out); err != nil {
		panic(err)
	}
	return out
}

func typeOf(v any) string {
	switch x := v.(type) {
	case nil:
		return "null"
	case bool:
		return "boolean"
	case float64:
		if x == float64(int64(x)) {
			return "integer"
		}
		return "number"
	case string:
		return "string"
	case []any:
		return "array"
	case map[string]any:
		return "object"
	}
	return "?"
}

func (d *Doc) validate(at string, schema any, v any) error {
	s := asMap(d.Ref(schema))
	if s == nil {
		return nil
	}
	if sub := asList(s["allOf"]); sub != nil {
		for _, x := range sub {
			if err := d.validate(at, x, v); err != nil {
				return err
			}
		}
	}
	if sub := asList(s["oneOf"]); sub != nil {
		n := 0
		for _, x := range sub {
			if d.validate(at, x, v) == nil {
				n++
			}
		}
		if n != 1 {
			return fmt.Errorf("%s: matches %d of the oneOf schemas, want 1", at, n)
		}
	}
	if ty := s["type"]; ty != nil {
		var tys []string
		if l, ok := ty.([]any); ok {
			for _, x := range l {
				tys = append(tys, fmt.Sprint(x))
			}
		} else {
			tys = []string{fmt.Sprint(ty)}
		}
		got := typeOf(v)
		ok := slices.Contains(tys, got) || (got == "integer" && slices.Contains(tys, "number"))
		if !ok {
			return fmt.Errorf("%s: is %s, want %s", at, got, strings.Join(tys, " or "))
		}
	}
	if e := asList(s["enum"]); e != nil {
		found := false
		for _, x := range e {
			found = found || normalize(x) == v
		}
		if !found {
			return fmt.Errorf("%s: %v is not one of %v", at, v, e)
		}
	}
	switch x := v.(type) {
	case string:
		if n, ok := num(s["minLength"]); ok && float64(utf8.RuneCountInString(x)) < n {
			return fmt.Errorf("%s: shorter than %v", at, n)
		}
		if n, ok := num(s["maxLength"]); ok && float64(utf8.RuneCountInString(x)) > n {
			return fmt.Errorf("%s: longer than %v", at, n)
		}
		if p, ok := s["pattern"].(string); ok && !regexp.MustCompile(p).MatchString(x) {
			return fmt.Errorf("%s: %q does not match %s", at, x, p)
		}
	case float64:
		if n, ok := num(s["minimum"]); ok && x < n {
			return fmt.Errorf("%s: %v is below %v", at, x, n)
		}
		if n, ok := num(s["maximum"]); ok && x > n {
			return fmt.Errorf("%s: %v is above %v", at, x, n)
		}
	case []any:
		if n, ok := num(s["minItems"]); ok && float64(len(x)) < n {
			return fmt.Errorf("%s: fewer than %v items", at, n)
		}
		if n, ok := num(s["maxItems"]); ok && float64(len(x)) > n {
			return fmt.Errorf("%s: more than %v items", at, n)
		}
		if it := s["items"]; it != nil {
			for i, e := range x {
				if err := d.validate(fmt.Sprintf("%s[%d]", at, i), it, e); err != nil {
					return err
				}
			}
		}
	case map[string]any:
		for _, r := range asList(s["required"]) {
			if _, ok := x[fmt.Sprint(r)]; !ok {
				return fmt.Errorf("%s: %v is required", at, r)
			}
		}
		if n, ok := num(s["maxProperties"]); ok && float64(len(x)) > n {
			return fmt.Errorf("%s: more than %v properties", at, n)
		}
		props := asMap(s["properties"])
		for k, e := range x {
			if p, ok := props[k]; ok {
				if err := d.validate(at+"."+k, p, e); err != nil {
					return err
				}
				continue
			}
			switch ap := s["additionalProperties"].(type) {
			case bool:
				if !ap {
					return fmt.Errorf("%s: %q is not a known field", at, k)
				}
			case map[string]any:
				if err := d.validate(at+"."+k, ap, e); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func num(v any) (float64, bool) {
	switch x := v.(type) {
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case float64:
		return x, true
	}
	return 0, false
}

// Mutation is a request body the schema forbids (or, for Allowed, one a
// lenient reader must still take).
type Mutation struct {
	Name    string
	Body    []byte
	Allowed bool
}

// Mutations makes bodies from example that break one rule of schema each:
// an unknown field (Allowed, when the schema allows additional properties),
// each required field left out, each enum field set to a word outside the
// enum, each string over its maxLength, each list over its maxItems, each
// map over its maxProperties, each number under its minimum. Only fields of
// the top level are mutated.
func (d *Doc) Mutations(schema map[string]any, example any) []Mutation {
	ex, _ := normalize(example).(map[string]any)
	if ex == nil {
		return nil
	}
	var out []Mutation
	add := func(name string, allowed bool, f func(m map[string]any)) {
		m := asMap(normalize(ex))
		f(m)
		b, _ := json.Marshal(m)
		out = append(out, Mutation{Name: name, Body: b, Allowed: allowed})
	}
	lenient := schema["additionalProperties"] != false
	add("unknown field", lenient, func(m map[string]any) { m["zzz_unknown"] = "x" })
	for _, r := range asList(schema["required"]) {
		k := fmt.Sprint(r)
		add("missing "+k, false, func(m map[string]any) { delete(m, k) })
	}
	props := asMap(schema["properties"])
	var keys []string
	for k := range props {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		p := asMap(d.Ref(props[k]))
		if _, present := ex[k]; !present {
			continue
		}
		if e := asList(p["enum"]); e != nil {
			add("enum "+k, false, func(m map[string]any) { m[k] = "bogus-enum-value" })
		}
		if n, ok := num(p["maxLength"]); ok {
			add("long "+k, false, func(m map[string]any) { m[k] = strings.Repeat("a", int(n)+1) })
		}
		if n, ok := num(p["maxItems"]); ok {
			it := asMap(d.Ref(p["items"]))
			if it["type"] == "string" {
				add("many "+k, false, func(m map[string]any) {
					l := make([]any, int(n)+1)
					for i := range l {
						l[i] = "a"
					}
					m[k] = l
				})
			}
		}
		if n, ok := num(p["maxProperties"]); ok {
			add("many "+k, false, func(m map[string]any) {
				o := map[string]any{}
				for i := 0; i <= int(n); i++ {
					o[fmt.Sprintf("k%d", i)] = "v"
				}
				m[k] = o
			})
		}
		if n, ok := num(p["minimum"]); ok {
			add("low "+k, false, func(m map[string]any) { m[k] = n - 1 })
		}
	}
	return out
}

// BodyCheck says how to hold one operation's request body against the
// handler.
type BodyCheck struct {
	// New makes an empty request struct, as the handler decodes into.
	New func() any
	// Do sends body to the handler of the operation and returns the status.
	// It may be nil when the operation is exercised some other way.
	Do func(body []byte) int
	// HandlerOnly lists the start of mutation names that the request
	// struct does not refuse by itself: a later layer does (for example the
	// service layer checks the counts of labels), and only Do sees them.
	HandlerOnly []string
	// Lenient declares the unknown-field policy of the operation. false is
	// strict (operator APIs: control, POST /releases): an unknown field is
	// answered 400, and the schema says additionalProperties: false. true
	// is for every plugin-facing API and the protocols between nodes: an
	// unknown field is ignored, the known fields are still validated, and
	// the schema leaves additionalProperties open. The test fails when the
	// declaration and the schema disagree.
	Lenient bool
}

// CheckBodies holds every JSON request body of the document against the
// handler. checks is by operation ("POST /v1/control/init"); an operation
// with a body and no entry is an error, so a new endpoint cannot skip this.
// For each operation: the documented example is read and validated by the
// request struct without error (the handler is not sent it: it would do the
// work); the example with an unknown field is refused (strict) or taken
// (lenient); and every other mutation (a missing required field, a value
// outside an enum, a limit exceeded) is refused by the struct and, when Do
// is set, answered 400 or 413 by the handler.
func CheckBodies(t *testing.T, d *Doc, checks map[string]BodyCheck) {
	t.Helper()
	seen := map[string]bool{}
	for _, op := range d.Ops() {
		schema, example, ok := d.Body(op)
		if !ok {
			continue
		}
		c, have := checks[op.Key()]
		if !have {
			t.Errorf("%s: %s has a request body and no BodyCheck", d.Name, op.Key())
			continue
		}
		seen[op.Key()] = true
		if example == nil {
			t.Errorf("%s: %s has no request example", d.Name, op.Key())
			continue
		}
		t.Run(op.Key(), func(t *testing.T) {
			eb, _ := json.Marshal(normalize(example))
			if err := read(c, eb); err != nil {
				t.Fatalf("the documented example is refused by the request struct: %v", err)
			}
			if schemaLenient := schema["additionalProperties"] != false; schemaLenient != c.Lenient {
				t.Errorf("the BodyCheck is lenient=%v but the schema says additionalProperties %v", c.Lenient, schema["additionalProperties"])
			}
			for _, m := range d.Mutations(schema, example) {
				err := read(c, m.Body)
				if m.Allowed && c.Lenient {
					if err != nil {
						t.Errorf("%s: a lenient request refused it: %v", m.Name, err)
					}
					continue
				}
				if m.Allowed && !c.Lenient {
					t.Errorf("%s: the schema allows it but the request is strict; set additionalProperties: false", m.Name)
					continue
				}
				handlerOnly := false
				for _, p := range c.HandlerOnly {
					handlerOnly = handlerOnly || strings.HasPrefix(m.Name, p)
				}
				if err == nil && !handlerOnly {
					t.Errorf("%s: the request struct took %s", m.Name, m.Body)
				}
				if handlerOnly && c.Do == nil {
					t.Errorf("%s: HandlerOnly needs Do", m.Name)
				}
				if c.Do != nil {
					if st := c.Do(m.Body); st != http.StatusBadRequest && st != http.StatusRequestEntityTooLarge {
						t.Errorf("%s: the handler answered %d, want 400", m.Name, st)
					}
				}
			}
		})
	}
	for k := range checks {
		if !seen[k] {
			t.Errorf("%s: BodyCheck for %s, which has no JSON request body in the document", d.Name, k)
		}
	}
}

// read decodes body the way the handler does (strict or lenient) and
// validates.
func read(c BodyCheck, body []byte) error {
	v := c.New()
	req := httptest.NewRequest("POST", "/", bytes.NewReader(body))
	if !c.Lenient {
		return upgrade.ReadJSONStrict(req, 16<<20, v)
	}
	return upgrade.ReadJSONLenient(req, 16<<20, v)
}

// Doc limits: Int reads a number at path in the schema component name, for
// tests that tie a documented limit to the constant in the code, e.g.
// Int(t, d, "PutRoutesRequest", "properties", "routes", "maxItems").
func Int(t testing.TB, d *Doc, schema string, path ...string) int {
	t.Helper()
	var cur any = d.Schema(schema)
	for _, p := range path {
		cur = d.Ref(asMap(cur)[p])
	}
	n, ok := num(cur)
	if !ok {
		t.Fatalf("%s: %s %v is not a number: %v", d.Name, schema, path, cur)
	}
	return int(n)
}

// Post returns a Do for BodyCheck: it sends body as a JSON request to h and
// returns the status.
func Post(h http.Handler, method, path string) func([]byte) int {
	path = regexp.MustCompile(`\{[^}]*\}`).ReplaceAllString(path, "x")
	return func(body []byte) int {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(method, path, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		h.ServeHTTP(rec, req)
		return rec.Code
	}
}
