package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/warren-mesh/warren-mesh/internal/daemon"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/go/selector"
)

// readManifests reads the YAML documents of a file ("-": stdin) as
// manifests. Unknown fields are refused here and again by Warren.
//
// Two shorthands are expanded before anything is signed: a
// Service whose spec carries `path` (with `args`, `env`, `workdir`) stands
// for a Program of the same name plus the Service, and, when exe is given
// (`warren node add <binary>`), a Program without `path` runs that binary and a
// Service without `program` gets a Program of its own name running it.
func readManifests(path, exe string) ([]daemon.Manifest, error) {
	var b []byte
	var err error
	if path == "-" {
		b, err = io.ReadAll(os.Stdin)
	} else {
		b, err = os.ReadFile(path)
	}
	if err != nil {
		return nil, err
	}
	dec := yaml.NewDecoder(bytes.NewReader(b))
	var out []daemon.Manifest
	for i := 1; ; i++ {
		var node yaml.Node
		if err := dec.Decode(&node); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		// yaml.v3's own checks (duplicate keys, alias bombs, anchors that
		// hold themselves) run when a node is decoded into a value, not when
		// it is only parsed, so decode it once before reading it by hand.
		var check any
		if err := node.Decode(&check); err != nil {
			return nil, fmt.Errorf("%s: document %d: %w", path, i, err)
		}
		budget := object.MaxPayload
		doc, err := yamlToJSON(&node, 0, &budget)
		if err != nil {
			return nil, fmt.Errorf("%s: document %d: %w", path, i, err)
		}
		if doc == nil {
			continue
		}
		raw, err := json.Marshal(doc)
		if err != nil {
			return nil, fmt.Errorf("%s: document %d: %w", path, i, err)
		}
		var m daemon.Manifest
		jd := json.NewDecoder(bytes.NewReader(raw))
		jd.DisallowUnknownFields()
		if err := jd.Decode(&m); err != nil {
			return nil, fmt.Errorf("%s: document %d: %w", path, i, err)
		}
		if m.Kind == "" || m.Metadata.Name == "" {
			return nil, fmt.Errorf("%s: document %d: kind and metadata.name are required", path, i)
		}
		out = append(out, m)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s: no objects", path)
	}
	return expand(out, exe)
}

func expand(in []daemon.Manifest, exe string) ([]daemon.Manifest, error) {
	programs := map[string]bool{}
	for _, m := range in {
		if m.Kind == object.KindProgram || m.Kind == object.KindExternalProgram {
			programs[m.Metadata.Name] = true
		}
	}
	var out []daemon.Manifest
	for _, m := range in {
		spec := map[string]json.RawMessage{}
		if len(m.Spec) > 0 {
			if err := json.Unmarshal(m.Spec, &spec); err != nil {
				return nil, fmt.Errorf("%s/%s: spec: %w", m.Kind, m.Metadata.Name, err)
			}
		}
		if spec == nil {
			spec = map[string]json.RawMessage{}
		}
		switch m.Kind {
		case object.KindProgram:
			if exe != "" && spec["path"] == nil && spec["artifact"] == nil {
				spec["path"], _ = json.Marshal(exe)
			}
		case object.KindService:
			prog := map[string]json.RawMessage{}
			for _, f := range []string{"path", "args", "env", "workdir"} {
				if v, ok := spec[f]; ok {
					prog[f] = v
					delete(spec, f)
				}
			}
			if spec["program"] == nil {
				if prog["path"] == nil && exe != "" && !programs[m.Metadata.Name] {
					prog["path"], _ = json.Marshal(exe)
				}
				spec["program"], _ = json.Marshal(m.Metadata.Name)
			}
			if prog["path"] != nil {
				var name string
				_ = json.Unmarshal(spec["program"], &name)
				if programs[name] {
					return nil, fmt.Errorf("in Service/%s: the shorthand path needs a Program of its own, but %s is declared", m.Metadata.Name, name)
				}
				programs[name] = true
				ps, _ := json.Marshal(prog)
				out = append(out, daemon.Manifest{Kind: object.KindProgram, Metadata: daemon.ManifestMetadata{Name: name}, Spec: ps})
			} else if len(prog) > 0 {
				return nil, fmt.Errorf("in Service/%s: args, env and workdir are shorthand that needs path", m.Metadata.Name)
			}
		}
		m.Spec, _ = json.Marshal(spec)
		out = append(out, m)
	}
	return out, nil
}

func warnSelectors(manifests []daemon.Manifest) {
	for _, m := range manifests {
		var spec struct {
			Allow, Reach, Inbound selector.PeerRules
			Services              []struct{ Allow selector.PeerRules }
		}
		if m.Kind != object.KindService && m.Kind != object.KindChild && m.Kind != object.KindNodePolicy {
			continue
		}
		if m.Kind == object.KindService {
			// Service inbound is a mode. NodePolicy inbound is a rule list.
			var service struct{ Allow, Reach selector.PeerRules }
			if json.Unmarshal(m.Spec, &service) != nil {
				continue
			}
			spec.Allow, spec.Reach = service.Allow, service.Reach
		} else if json.Unmarshal(m.Spec, &spec) != nil {
			continue
		}
		warn := func(field string, rules selector.PeerRules) {
			for _, warning := range selector.TrustWarnings(rules) {
				fmt.Fprintf(termErr(), "%s/%s %s: %s\n", m.Kind, m.Metadata.Name, field, warning)
			}
			for i, rule := range rules {
				if rule.Labels != "" {
					fmt.Fprintf(termErr(), "%s/%s %s rule %d uses service labels asserted by the hosting node\n", m.Kind, m.Metadata.Name, field, i)
				}
			}
		}
		warn("allow", spec.Allow)
		warn("reach", spec.Reach)
		warn("inbound", spec.Inbound)
		for _, service := range spec.Services {
			warn("service allow", service.Allow)
		}
	}
}

// templatePath is the `warren node add` template beside a binary:
// <binary>.warren.yaml, with a Windows .exe left out, so warren-update.exe
// and warren-update share warren-update.warren.yaml.
func templatePath(binary string) string {
	if len(binary) > 4 && strings.EqualFold(binary[len(binary)-4:], ".exe") {
		binary = binary[:len(binary)-4]
	}
	return binary + ".warren.yaml"
}

// mergeWithExisting is how `warren node add` treats a template's objects that
// already exist in its scope (node "" is this node; with --node, the
// objects the target committed, as this node has them). An existing object
// is "ours" when this side applied it: locally, the daemon's `local` (staged,
// or committed by this node with no other author, request or bundle); with
// --node, an object whose warren/by is this node's key, with no bundle and
// no owners (our own accepted request, also after the target's operator
// toggled it). Then:
//
//  1. missing: the template's object;
//  2. not ours: left untouched (not sent), with a note naming its author, so
//     add never re-signs someone else's spec;
//  3. ours: the existing labels and user annotations are kept, and
//     a. a Program takes the template's spec but keeps its `enabled`, with a
//     note when anything else changes;
//     b. a plugin role (plugin.warren/v1: Link, Admission, Supervisor,
//     StoreAccess) of the same program keeps its spec; of another program
//     it takes the template's spec and metadata, with a note;
//     c. any other kind keeps its spec.
//     In b (same program) and c, a spec that differs from the template's
//     gets a note with the commands to edit it.
//  4. a Program and an ExternalProgram of one name: refused, whoever wrote
//     the existing one.
//
// The objects are read and then applied without a compare-and-set: a change
// to them between the two (by the node's operator or a request) is
// overwritten by what add sends.
func mergeWithExisting(ctx context.Context, c *client, node, template string, objs []daemon.Manifest, notes io.Writer) ([]daemon.Manifest, error) {
	self := ""
	if node != "" {
		var st struct {
			Key string `json:"key"`
		}
		if err := c.call(ctx, http.MethodGet, "/v1/control/status", nil, &st); err != nil { // output:ok reads the answer for its own logic and prints none of it
			return nil, err
		}
		self = st.Key
	}
	scope := ""
	if node != "" {
		scope = " --node " + node
	}
	var out []daemon.Manifest
	for _, m := range objs {
		// A Program and an ExternalProgram share their names.
		if clash := map[string]string{object.KindProgram: object.KindExternalProgram,
			object.KindExternalProgram: object.KindProgram}[m.Kind]; clash != "" {
			if e, err := existingObject(ctx, c, node, clash, m.Metadata.Name); err != nil {
				return nil, err
			} else if e != nil {
				return nil, fmt.Errorf("the template's %s/%s would replace %s/%s on the node; delete that first or rename the template's",
					m.Kind, m.Metadata.Name, clash, m.Metadata.Name)
			}
		}
		e, err := existingObject(ctx, c, node, m.Kind, m.Metadata.Name)
		if err != nil {
			return nil, err
		}
		if e == nil {
			out = append(out, m)
			continue
		}
		id := m.Kind + "/" + m.Metadata.Name
		if !e.ours(node, self) {
			fmt.Fprintf(notes, "warren node add: left %s alone: it was written by %s\n", id, e.author(node, self))
			continue
		}
		spec := map[string]json.RawMessage{}
		if len(m.Spec) > 0 {
			if err := json.Unmarshal(m.Spec, &spec); err != nil {
				return nil, fmt.Errorf("%s: %w", id, err)
			}
		}
		existing := e.Object.Spec
		if existing == nil {
			existing = map[string]json.RawMessage{}
		}
		keepMeta := true
		edit := fmt.Sprintf("warren node add: kept %s as the node has it; to take the template's, edit it: warren get %s %s -o manifest%s > f; edit f; warren apply -f f%s\n",
			id, m.Kind, m.Metadata.Name, scope, scope)
		group, _ := object.Group(m.Kind)
		switch {
		case m.Kind == object.KindProgram:
			if v, ok := existing["enabled"]; ok {
				spec["enabled"] = v
			} else {
				delete(spec, "enabled")
			}
			if !sameSpec(existing, spec) {
				fmt.Fprintf(notes, "warren node add: updated %s from the template\n", id)
			}
		case group == object.GroupPlugin:
			var was, now string
			_ = json.Unmarshal(existing["program"], &was)
			_ = json.Unmarshal(spec["program"], &now)
			if was == now {
				if !sameSpec(existing, spec) {
					fmt.Fprint(notes, edit)
				}
				spec = existing
				break
			}
			keepMeta = false
			fmt.Fprintf(notes, "warren node add: %s was filled by program %q and is now filled by %q; its spec is reset to the template's\n",
				id, was, now)
		default:
			if !sameSpec(existing, spec) {
				fmt.Fprint(notes, edit)
			}
			spec = existing
		}
		if keepMeta {
			m.Metadata.Labels = e.Object.Metadata.Labels
			m.Metadata.Annotations = userAnnotations(e.Object.Metadata.Annotations)
		}
		raw, err := compactJSON(spec)
		if err != nil {
			return nil, err
		}
		m.Spec = raw
		out = append(out, m)
	}
	return out, nil
}

// existing is an object as GET /v1/control/objects shows it.
type existing struct {
	Object struct {
		APIVersion string `json:"apiVersion"`
		Kind       string `json:"kind"`
		Metadata   struct {
			Name        string            `json:"name"`
			Labels      map[string]string `json:"labels"`
			Annotations map[string]string `json:"annotations"`
			Owners      []json.RawMessage `json:"owners"`
		} `json:"metadata"`
		Spec map[string]json.RawMessage `json:"spec"`
	} `json:"object"`
	Signer string `json:"signer"`
	Staged bool   `json:"staged"`
	Local  bool   `json:"local"`
}

// ours reports whether this side applied the object (see mergeWithExisting).
func (e *existing) ours(node, self string) bool {
	if node == "" {
		return e.Local || e.Staged
	}
	a := e.Object.Metadata.Annotations
	_, bundle := a[object.AnnBundle]
	return self != "" && a[object.AnnBy] == self && !bundle && len(e.Object.Metadata.Owners) == 0
}

// author names who wrote an object that is not ours.
func (e *existing) author(node, self string) string {
	a := e.Object.Metadata.Annotations
	by := a[object.AnnBy]
	_, bundle := a[object.AnnBundle]
	_, request := a[object.AnnRequest]
	switch {
	case bundle:
		return "a bundle"
	case strings.HasPrefix(by, "local:"):
		return "program " + strings.TrimPrefix(by, "local:")
	case len(e.Object.Metadata.Owners) > 0:
		return "a Distribution"
	case by != "" && by != self:
		return by
	case request:
		return "a Distribution"
	case node != "":
		return node + "'s operator"
	}
	return "another author"
}

// existingObject reads an object the node has (node "" is this one, staged
// objects included outside a mesh); nil when there is none.
func existingObject(ctx context.Context, c *client, node, kind, name string) (*existing, error) {
	q := url.Values{"kind": {kind}, "name": {name}}
	if node != "" {
		q.Set("node", node)
	}
	var res struct {
		Objects []existing `json:"objects"`
	}
	if err := c.call(ctx, http.MethodGet, "/v1/control/objects?"+q.Encode(), nil, &res); err != nil { // output:ok reads the answer for its own logic and prints none of it
		return nil, err
	}
	if len(res.Objects) == 0 {
		return nil, nil
	}
	return &res.Objects[0], nil
}

// userAnnotations are the annotations without the `warren/` keys, which an
// operator cannot send, or nil when none are left.
func userAnnotations(a map[string]string) map[string]string {
	if out := object.UserAnnotations(a); len(out) > 0 {
		return out
	}
	return nil
}

// compactJSON encodes v without HTML escaping, so sections keep their bytes.
func compactJSON(v any) (json.RawMessage, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSpace(buf.Bytes()), nil
}

// sameSpec compares two specs as JSON values.
func sameSpec(a, b map[string]json.RawMessage) bool {
	norm := func(m map[string]json.RawMessage) string {
		raw, _ := json.Marshal(m)
		v, _ := decodeJSON(raw) // numbers as written
		out, _ := json.Marshal(v)
		return string(out)
	}
	return norm(a) == norm(b)
}

// manifestOf turns an object as stored into the manifest that applies it
// again: apiVersion, kind, metadata (name, labels, the annotations without
// `warren/` keys) and spec, for `warren get -o manifest`.
func manifestOf(raw json.RawMessage) (map[string]any, error) {
	var o struct {
		APIVersion string `json:"apiVersion"`
		Kind       string `json:"kind"`
		Metadata   struct {
			Name        string            `json:"name"`
			Labels      map[string]string `json:"labels"`
			Annotations map[string]string `json:"annotations"`
		} `json:"metadata"`
		Spec json.RawMessage `json:"spec"`
	}
	if err := json.Unmarshal(raw, &o); err != nil {
		return nil, err
	}
	meta := map[string]any{"name": o.Metadata.Name}
	if len(o.Metadata.Labels) > 0 {
		meta["labels"] = o.Metadata.Labels
	}
	if a := userAnnotations(o.Metadata.Annotations); len(a) > 0 {
		meta["annotations"] = a
	}
	m := map[string]any{"apiVersion": o.APIVersion, "kind": o.Kind, "metadata": meta}
	if len(o.Spec) > 0 {
		m["spec"] = o.Spec
	}
	return m, nil
}

// checkTargetNode refuses --node "*" for a command that changes one node:
// "*" lists every signer's objects for get and names no node to change.
func checkTargetNode(cmd, node string) error {
	if node == "*" {
		what := "changes one node"
		if cmd == "describe" {
			what = "describes one node's copy"
		}
		return fmt.Errorf("%s %s: --node takes a member's name or key, not \"*\"", cmd, what)
	}
	return nil
}

// runAdd is `warren node add`: it reads the template beside exe, merges it with
// what the node has (mergeWithExisting, notes on stderr) and applies the
// rest, printing each change on stdout.
func runAdd(ctx context.Context, c *client, node, exe string, stdout, stderr io.Writer) error {
	objs, err := readManifests(templatePath(exe), exe)
	if err != nil {
		return err
	}
	if objs, err = mergeWithExisting(ctx, c, node, templatePath(exe), objs, stderr); err != nil {
		return err
	}
	if len(objs) == 0 {
		fmt.Fprintln(stderr, "warren node add: nothing to apply")
		return nil
	}
	warnSelectors(objs)
	var res changesResponse
	if err := c.call(ctx, http.MethodPost, "/v1/control/apply", map[string]any{"node": node, "objects": objs}, &res); err != nil { // output:ok prints each change line of the answer through changeLine and the cleaned writer it is given
		return err
	}
	for _, ch := range res.Changes {
		fmt.Fprintln(stdout, changeLine(ch.Kind, ch.Name, ch.Outcome, ch.Reason, ch.Generation))
	}
	return changesError(res)
}

// jsonNumber is what JSON accepts as a number, and so what a manifest may
// hold as one: no leading +, no hex, octal or underscores, no .inf or .nan.
var jsonNumber = regexp.MustCompile(`^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?$`)

// yamlToJSON reads a YAML node as a JSON value. A number is kept exactly as
// it was written (9007199254740993.0 stays so, an integer past 64 bits stays
// whole), and anything that is not a JSON number (.inf, 0x1F, +1, 1_000) is
// refused rather than turned into some other value. Aliases and merge keys
// are followed, and the JSON it adds up to may not pass about budget bytes
// (counted as it is emitted, so an alias that repeats a large scalar cannot
// blow up into something no object may be). The count is of the text as
// written; json.Marshal writes <, > and & and control characters as six byte
// escapes, so the JSON can reach about six times the budget, still a bound.
func yamlToJSON(n *yaml.Node, depth int, budget *int) (any, error) {
	if depth > 64 {
		return nil, errors.New("too deeply nested")
	}
	spend := func(n int) error {
		if *budget -= n; *budget < 0 {
			return fmt.Errorf("the document is too large: it is more than %d bytes of JSON once aliases are followed", object.MaxPayload)
		}
		return nil
	}
	// Only the core schema's tags: a custom tag would be dropped, and
	// !!binary decoded, without a word.
	switch n.Kind {
	case yaml.MappingNode:
		if t := n.ShortTag(); t != "!!map" {
			return nil, fmt.Errorf("line %d: the tag %s is not accepted", n.Line, t)
		}
	case yaml.SequenceNode:
		if t := n.ShortTag(); t != "!!seq" {
			return nil, fmt.Errorf("line %d: the tag %s is not accepted", n.Line, t)
		}
	}
	switch n.Kind {
	case yaml.DocumentNode:
		if len(n.Content) == 0 {
			return nil, nil
		}
		return yamlToJSON(n.Content[0], depth+1, budget)
	case yaml.AliasNode:
		return yamlToJSON(n.Alias, depth+1, budget)
	case yaml.SequenceNode:
		if err := spend(2 + len(n.Content)); err != nil {
			return nil, err
		}
		out := make([]any, 0, len(n.Content))
		for _, c := range n.Content {
			v, err := yamlToJSON(c, depth+1, budget)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		return out, nil
	case yaml.MappingNode:
		if err := spend(2); err != nil {
			return nil, err
		}
		out := map[string]any{}
		var merges []*yaml.Node
		for i := 0; i+1 < len(n.Content); i += 2 {
			k, v := n.Content[i], n.Content[i+1]
			if k.Kind == yaml.ScalarNode && k.Value == "<<" && k.ShortTag() == "!!merge" {
				merges = append(merges, v)
				continue
			}
			if k.Kind != yaml.ScalarNode || k.ShortTag() != "!!str" {
				return nil, fmt.Errorf("line %d: a key must be a string", k.Line)
			}
			if err := spend(len(k.Value) + 4); err != nil {
				return nil, err
			}
			val, err := yamlToJSON(v, depth+1, budget)
			if err != nil {
				return nil, err
			}
			out[k.Value] = val
		}
		// Merged mappings fill in what the mapping itself does not say.
		for _, m := range merges {
			for m.Kind == yaml.AliasNode {
				m = m.Alias
			}
			srcs := []*yaml.Node{m}
			if m.Kind == yaml.SequenceNode {
				srcs = m.Content
			}
			for _, src := range srcs {
				v, err := yamlToJSON(src, depth+1, budget)
				if err != nil {
					return nil, err
				}
				mm, ok := v.(map[string]any)
				if !ok {
					return nil, fmt.Errorf("line %d: a merge takes mappings", src.Line)
				}
				for k, val := range mm {
					if _, set := out[k]; !set {
						out[k] = val
					}
				}
			}
		}
		return out, nil
	case yaml.ScalarNode:
		// A number is written as it is, a bool and null are short; only a
		// string is quoted.
		cost := len(n.Value) + 2
		switch n.ShortTag() {
		case "!!int", "!!float":
			cost = len(n.Value)
		case "!!bool":
			cost = 5
		case "!!null":
			cost = 4
		}
		if err := spend(cost); err != nil {
			return nil, err
		}
		switch n.ShortTag() {
		case "!!int", "!!float":
			if !jsonNumber.MatchString(n.Value) {
				return nil, fmt.Errorf("line %d: %q is not a number JSON can say", n.Line, n.Value)
			}
			return json.Number(n.Value), nil
		case "!!null":
			return nil, nil
		case "!!str", "!!timestamp", "!!merge":
			// A timestamp is the text as written, not a time rewritten.
			if plainNumber(n) {
				return json.Number(n.Value), nil
			}
			return n.Value, nil
		case "!!bool":
			if n.Value == "true" || n.Value == "True" || n.Value == "TRUE" {
				return true, nil
			}
			if n.Value == "false" || n.Value == "False" || n.Value == "FALSE" {
				return false, nil
			}
		}
		return nil, fmt.Errorf("line %d: %s is not a JSON value", n.Line, n.ShortTag())
	}
	return nil, fmt.Errorf("line %d: unsupported YAML", n.Line)
}
