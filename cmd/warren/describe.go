package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/termsafe"
)

// runDescribe writes a human summary of one object: who signed it, what the
// kind's printer columns show, how it is doing, what refers to it and the
// rest of its spec. A peer or member is described from the views.
func runDescribe(c *client, w io.Writer, word, name, node string) error {
	r, err := resourceFor(word, verbDescribe)
	if err != nil {
		return err
	}
	if r.isView() {
		if node != "" {
			return fmt.Errorf("%s is what this node sees: --node does not apply", r.Name)
		}
		return describeViewItem(c, w, r, name)
	}
	kind := r.Name
	res, err := fetchObjects(context.Background(), c, kind, name, node)
	if err != nil {
		return err
	}
	if len(res.Objects) == 0 {
		if kind == object.KindNode && name != "node" {
			return fmt.Errorf("no Node named %q: Node objects are all named \"node\"; use describe node node --node %s", name, name)
		}
		return fmt.Errorf("no %s named %q", kind, name)
	}
	if len(res.Objects) > 1 {
		return fmt.Errorf("%s/%s is held for several signers: pass --node <name>", kind, name)
	}
	o := res.Objects[0]
	var head objectHead
	var obj any
	if err := json.Unmarshal(o.Object, &head); err != nil {
		return err
	}
	_ = json.Unmarshal(o.Object, &obj)
	d := &doc{wide: true}
	d.kv("Name", head.Metadata.Name)
	d.kv("Kind", head.Kind)
	signer := o.Signer
	if n := c.memberNames()[o.Signer]; n != "" {
		signer = n + " (" + shortKey(o.Signer) + ")"
	}
	d.kv("Signer", signer)
	if o.Seq != 0 {
		d.kv("Sequence", fmt.Sprint(o.Seq))
	}
	if t, err := hlc.Parse(head.Metadata.Created); err == nil && t.Wall > 0 {
		d.kv("Age", relAge(time.Unix(0, t.Wall)))
	}
	d.kv("Digest", shortDigest(o.Digest))
	var flags []string
	for _, f := range []struct {
		on   bool
		name string
	}{{o.Staged, "staged"}, {o.Request, "request"}, {o.Local, "local"}} {
		if f.on {
			flags = append(flags, f.name)
		}
	}
	d.kv("Flags", strings.Join(flags, ","))
	var meta struct {
		Metadata struct {
			Labels      map[string]string `json:"labels"`
			Annotations map[string]string `json:"annotations"`
		} `json:"metadata"`
	}
	_ = json.Unmarshal(o.Object, &meta)
	d.kv("Labels", labelText(meta.Metadata.Labels))
	d.kv("Annotations", labelText(userAnnotations(meta.Metadata.Annotations)))
	p, _ := object.PrintOf(kind)
	for _, col := range p.Columns {
		d.kv(strings.ToUpper(col.Header[:1])+strings.ToLower(col.Header[1:]), columnValue(obj, col))
	}
	if kind == object.KindProgram {
		describeProgramState(c, d, head.Metadata.Name, node)
	}
	describeRelated(c, d, kind, head.Metadata.Name, node)
	var parts struct {
		Spec json.RawMessage `json:"spec"`
		Body json.RawMessage `json:"body"`
	}
	_ = json.Unmarshal(o.Object, &parts)
	for _, sec := range []struct {
		title string
		raw   json.RawMessage
	}{{"SPEC", parts.Spec}, {"BODY", parts.Body}} {
		if len(sec.raw) == 0 {
			continue
		}
		y, err := objectYAML(sec.raw, false)
		if err != nil {
			d.section(sec.title)
			d.line("  <not shown: " + sec.title + " does not render as YAML; use get -o json>")
			continue
		}
		if strings.TrimSpace(string(y)) != "{}" {
			d.section(sec.title)
			for _, l := range strings.Split(strings.TrimRight(string(y), "\n"), "\n") {
				d.line("  " + l)
			}
		}
	}
	d.flush()
	_, err = io.WriteString(w, d.buf.String())
	return err
}

// describeProgramState adds what the node's status says of a Program.
func describeProgramState(c *client, d *doc, name, node string) {
	path := "/v1/control/status"
	if node != "" {
		path = "/v1/control/manage/status?node=" + url.QueryEscape(node)
	}
	var st struct {
		Programs []struct {
			Name     string `json:"name"`
			State    string `json:"state"`
			Since    string `json:"since"`
			Detail   string `json:"detail"`
			PID      int    `json:"pid"`
			Restarts int    `json:"restarts"`
			Enabled  bool   `json:"enabled"`
		} `json:"programs"`
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if c.call(ctx, "GET", path, nil, &st) != nil { // output:ok read to describe one object, written by describe
		return
	}
	for _, p := range st.Programs {
		if p.Name != name {
			continue
		}
		d.kv("State", p.State)
		d.kv("Since", ageOf(p.Since))
		d.kv("Restarts", fmt.Sprint(p.Restarts))
		if p.PID != 0 {
			d.kv("PID", fmt.Sprint(p.PID))
		}
		d.kv("Detail", p.Detail)
	}
}

// describeRelated lists the objects that name this one: the Services,
// Links and the like of a Program, the Rollouts of a Distribution.
func describeRelated(c *client, d *doc, kind, name, node string) {
	field := map[string]string{object.KindProgram: "program", object.KindDistribution: "distribution"}[kind]
	if field == "" {
		return
	}
	q := url.Values{}
	if node != "" {
		q.Set("node", node)
	}
	var res objectsResponse
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if c.call(ctx, "GET", "/v1/control/objects?"+q.Encode(), nil, &res) != nil { // output:ok read for the objects that refer to this one
		return
	}
	var rel []string
	for _, o := range res.Objects {
		var x struct {
			Kind     string `json:"kind"`
			Metadata struct{ Name string }
			Spec     map[string]any `json:"spec"`
		}
		if json.Unmarshal(o.Object, &x) != nil || !(x.Spec[field] == name || listHas(x.Spec["programs"], name, kind == object.KindProgram)) {
			continue
		}
		rel = append(rel, x.Kind+"/"+x.Metadata.Name)
	}
	if len(rel) > 0 {
		d.section("RELATED")
		for _, r := range rel {
			d.line("  " + r)
		}
	}
}

// describeViewItem describes one item of a view: every field the endpoint
// reports for it, found by name or key. The view is data (its endpoint and
// the keys of its list and names), so this has no case for peers or members.
func describeViewItem(c *client, w io.Writer, r resource, name string) error {
	var raw map[string]json.RawMessage
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := c.call(ctx, "GET", r.Endpoint, nil, &raw); err != nil { // output:ok read for a summary, shown below
		return explain(err)
	}
	var items []map[string]any
	if err := json.Unmarshal(raw[r.ListKey], &items); err != nil {
		return err
	}
	if name == "" {
		return fmt.Errorf("describe %s needs a name", r.Singular)
	}
	var found []map[string]any
	for _, it := range items {
		if it[r.NameKey] == name || (r.KeyKey != "" && it[r.KeyKey] == name) {
			found = append(found, it)
		}
	}
	if len(found) > 1 {
		return fmt.Errorf("%q names %d %ss: give the key", name, len(found), r.Singular)
	}
	if len(found) == 1 {
		it := found[0]
		keys := make([]string, 0, len(it))
		for k := range it {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		d := &doc{}
		for _, k := range keys {
			label := termsafe.Line(k)
			if label == "" {
				continue
			}
			rs := []rune(label)
			d.kv(strings.ToUpper(string(rs[0]))+string(rs[1:]), viewValue(it[k]))
		}
		d.flush()
		_, err := io.WriteString(w, d.buf.String())
		return err
	}
	return fmt.Errorf("no %s named %q", r.Singular, name)
}

// viewValue shows one reported field on a line.
func viewValue(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case bool:
		return yesNo(x)
	case map[string]any:
		m := map[string]string{}
		for k, e := range x {
			m[k] = fmt.Sprint(e)
		}
		return labelText(m)
	case []any:
		var out []string
		for _, e := range x {
			out = append(out, fmt.Sprint(e))
		}
		return strings.Join(out, ",")
	}
	return fmt.Sprint(v)
}

// listHas reports whether a decoded list holds name, when asked to look (a
// Secret or a StoreAccess names its programs in a list).
func listHas(v any, name string, look bool) bool {
	l, ok := v.([]any)
	if !look || !ok {
		return false
	}
	for _, e := range l {
		if e == name {
			return true
		}
	}
	return false
}
