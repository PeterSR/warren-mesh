package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/object"
)

// runDescribe writes a human summary of one object: who signed it, what the
// kind's printer columns show, how it is doing, what refers to it and the
// rest of its spec. A peer or member is described from the views.
func runDescribe(c *client, w io.Writer, word, name, node string) error {
	if p, ok := pseudoKind(word); ok {
		return describeMember(c, w, p, name)
	}
	kind, err := resolveWord(word)
	if err != nil {
		return err
	}
	res, err := fetchObjects(c, kind, name, node)
	if err != nil {
		return err
	}
	if len(res.Objects) == 0 {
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
	p, _ := object.PrintOf(kind)
	for _, col := range p.Columns {
		d.kv(strings.ToUpper(col.Header[:1])+strings.ToLower(col.Header[1:]), columnValue(obj, col))
	}
	if kind == object.KindProgram {
		describeProgramState(c, d, head.Metadata.Name, node)
	}
	describeRelated(c, d, kind, head.Metadata.Name, node)
	if !object.IsFact(kind) {
		m, err := manifestOf(o.Object)
		if err != nil {
			return err
		}
		if spec, ok := m["spec"]; ok {
			if y, err := yamlOf(spec); err == nil && strings.TrimSpace(string(y)) != "{}" {
				d.section("SPEC")
				for _, l := range strings.Split(strings.TrimRight(string(y), "\n"), "\n") {
					d.line("  " + l)
				}
			}
		}
	} else if len(o.Object) > 0 {
		var b struct {
			Body json.RawMessage `json:"body"`
		}
		if json.Unmarshal(o.Object, &b) == nil && len(b.Body) > 0 {
			if y, err := yamlOf(b.Body); err == nil {
				d.section("BODY")
				for _, l := range strings.Split(strings.TrimRight(string(y), "\n"), "\n") {
					d.line("  " + l)
				}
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
	if c.call(ctx, "GET", path, nil, &st) != nil {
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
	if c.call(ctx, "GET", "/v1/control/objects?"+q.Encode(), nil, &res) != nil {
		return
	}
	var rel []string
	for _, o := range res.Objects {
		var x struct {
			Kind     string `json:"kind"`
			Metadata struct{ Name string }
			Spec     map[string]any `json:"spec"`
		}
		if json.Unmarshal(o.Object, &x) != nil || x.Spec[field] != name {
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

// describeMember describes one member or peer, from the views.
func describeMember(c *client, w io.Writer, view, name string) error {
	if view == pseudoMembers {
		var res membersResponse
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := c.call(ctx, "GET", "/v1/control/members", nil, &res); err != nil {
			return explain(err)
		}
		for _, m := range res.Members {
			if m.Name == name || m.Key == name {
				d := &doc{}
				d.kv("Name", m.Name)
				d.kv("Key", m.Key)
				d.kv("Active", yesNo(m.Active))
				d.kv("Left", yesNo(m.Left))
				d.flush()
				_, err := io.WriteString(w, d.buf.String())
				return err
			}
		}
		return fmt.Errorf("no member named %q", name)
	}
	var res peersResponse
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := c.call(ctx, "GET", "/v1/control/peers", nil, &res); err != nil {
		return explain(err)
	}
	for _, p := range res.Peers {
		if p.Name == name || p.Key == name {
			d := &doc{}
			d.kv("Name", p.Name)
			d.kv("Key", p.Key)
			d.kv("Active", yesNo(p.Active))
			d.kv("Up", yesNo(p.Up))
			d.kv("Clock", p.Clock)
			d.kv("Offset", p.Offset)
			d.kv("RTT", p.RTT)
			d.kv("Last seen", p.LastSeen)
			d.kv("Labels", labelText(p.Labels))
			d.flush()
			_, err := io.WriteString(w, d.buf.String())
			return err
		}
	}
	return fmt.Errorf("no peer named %q", name)
}
