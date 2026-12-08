package main

import (
	"context"
	"fmt"
	"io"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
)

// The resource table is what the verbs ask: which word names what, and what
// can be done to it. Real kinds come from the kind registry
// (internal/object) and get the object verbs; the runnable ones also get
// logs, stop and start from their Runnable data. Views are what the node
// reports but does not store as objects (peers, members): each names the
// control endpoint that lists it and the output view that shows it, and has
// get and describe only. Every verb resolves its word here and is refused
// here, so a verb has no case for a particular resource.

type verb string

const (
	verbGet      verb = "get"
	verbDescribe verb = "describe"
	verbApply    verb = "apply"
	verbEdit     verb = "edit"
	verbDelete   verb = "delete"
	verbLogs     verb = "logs"
	verbStop     verb = "stop"
	verbStart    verb = "start"
)

type resource struct {
	Name     string // the kind, or the view's name
	Singular string
	Plural   string
	Short    []string
	Verbs    []verb
	// For a real kind: what runs behind it (nil when nothing does).
	Runnable *object.Runnable
	// For a view: the control endpoint that lists it (GET), the key of the
	// list in the answer, the key of an item's name, and the entry of
	// `views` that shows it.
	Endpoint string
	ListKey  string
	NameKey  string
	KeyKey   string // the key of an item's key, which also names it
	View     string
}

func (r resource) isView() bool { return r.View != "" }

func (r resource) supports(v verb) bool { return slices.Contains(r.Verbs, v) }

// kindWord is how the resource is written lower case.
func (r resource) kindWord() string { return r.Singular }

// views are the resources that are not kinds. Tests add their own.
var viewResources = []resource{
	{Name: "peers", Singular: "peer", Plural: "peers", Verbs: []verb{verbGet, verbDescribe},
		Endpoint: "/v1/control/peers", ListKey: "peers", NameKey: "name", KeyKey: "key", View: "peers"},
	{Name: "members", Singular: "member", Plural: "members", Verbs: []verb{verbGet, verbDescribe},
		Endpoint: "/v1/control/members", ListKey: "members", NameKey: "name", KeyKey: "key", View: "members"},
}

// runnableOf is what runs, by kind; a test replaces it to add a runnable kind.
var runnableOf = object.RunnableKinds

// kindResource builds the resource of a registry kind.
func kindResource(kind string) resource {
	p, _ := object.PrintOf(kind)
	r := resource{Name: kind, Singular: p.Singular, Plural: p.Plural, Short: p.Short, Verbs: []verb{verbGet, verbDescribe}}
	if r.Singular == "" {
		r.Singular = strings.ToLower(kind)
	}
	// A fact is its author's: it is neither applied, edited nor deleted by
	// an operator (an Endorsement is revoked with mesh endorse).
	if !object.IsFact(kind) {
		r.Verbs = append(r.Verbs, verbDelete, verbApply)
		if kind != object.KindSecret { // a Secret's values are never a manifest
			r.Verbs = append(r.Verbs, verbEdit)
		}
	}
	if run, ok := runnableOf()[kind]; ok {
		r.Runnable = &run
		if run.LogsRemote != "" || run.LogsLocal != "" {
			r.Verbs = append(r.Verbs, verbLogs)
		}
		if run.Enable != "" {
			r.Verbs = append(r.Verbs, verbStop, verbStart)
		}
	}
	return r
}

// resources lists every resource: the kinds by name, then the views.
func resources() []resource {
	kinds := object.Kinds()
	slices.Sort(kinds)
	var out []resource
	for _, k := range kinds {
		out = append(out, kindResource(k))
	}
	// A runnable kind a test registers that the registry does not know.
	for k := range runnableOf() {
		if !slices.Contains(kinds, k) {
			out = append(out, kindResource(k))
		}
	}
	return append(out, viewResources...)
}

// lookup finds the resource a word names: name, singular, plural or short
// name, in any case.
func lookup(word string) (resource, error) {
	w := strings.ToLower(word)
	for _, r := range resources() {
		if w == strings.ToLower(r.Name) || w == r.Singular || w == r.Plural || slices.Contains(r.Short, w) {
			return r, nil
		}
	}
	return resource{}, fmt.Errorf("unknown kind %q (see warren api-resources for the kinds and views)", word)
}

// require refuses a verb the resource does not support.
func (r resource) require(v verb) error {
	if r.supports(v) {
		return nil
	}
	return fmt.Errorf("%s does not support %s", r.Name, v)
}

// resourceFor is lookup and require in one.
func resourceFor(word string, v verb) (resource, error) {
	r, err := lookup(word)
	if err != nil {
		return r, err
	}
	return r, r.require(v)
}

// splitKindName reads kind/name written as one word.
func splitKindName(word string) (kind, name string, ok bool) {
	return strings.Cut(word, "/")
}

// resourceArgs reads the resource and name words of a verb: a resource (any
// spelling), then a name, or resource/name in one word. A word nobody knows,
// or a verb the resource lacks, is an error. With no words there is no
// resource.
func resourceArgs(pos []string, v verb) (r resource, name string, err error) {
	if len(pos) == 0 {
		return r, "", nil
	}
	word := pos[0]
	rest := pos[1:]
	if w, n, ok := splitKindName(word); ok {
		if n == "" {
			return r, "", fmt.Errorf("%q: kind/name needs a name", word)
		}
		if len(rest) > 0 {
			return r, "", fmt.Errorf("%q is kind/name: give nothing after it", word)
		}
		word, rest = w, []string{n}
	}
	if len(rest) > 1 {
		return r, "", fmt.Errorf("too many arguments: a kind and a name")
	}
	if r, err = resourceFor(word, v); err != nil {
		return r, "", err
	}
	if len(rest) == 1 {
		name = rest[0]
	}
	return r, name, nil
}

// fetchObjects lists the objects of a kind (and name) the node holds.
func fetchObjects(ctx context.Context, c *client, kind, name, node string) (objectsResponse, error) {
	q := url.Values{"kind": {kind}}
	if name != "" {
		q.Set("name", name)
	}
	if node != "" {
		q.Set("node", node)
	}
	var res objectsResponse
	ctx, cancel := context.WithTimeout(ctx, 6*time.Minute)
	defer cancel()
	if err := c.call(ctx, "GET", "/v1/control/objects?"+q.Encode(), nil, &res); err != nil { // output:ok read for a summary, shown by the caller
		return res, explain(err)
	}
	return res, nil
}

// runAPIResources prints the table, as `warren api-resources`.
func runAPIResources(w io.Writer) error {
	d := &doc{wide: true}
	var rows [][]string
	for _, r := range resources() {
		kind := "kind"
		if r.isView() {
			kind = "view"
		}
		var vs []string
		for _, v := range r.Verbs {
			vs = append(vs, string(v))
		}
		rows = append(rows, []string{r.Plural, strings.Join(r.Short, ","), kind, strings.Join(vs, ",")})
	}
	d.table([]col{{"NAME", false}, {"SHORT NAMES", false}, {"TYPE", false}, {"VERBS", false}}, rows)
	_, err := w.Write(d.buf.Bytes())
	return err
}

// objectWords reads the words of describe and edit: a resource and a name,
// either way written, and a --node that names one node.
func objectWords(cmd string, pos []string, node string) (resource, string, error) {
	r, name, err := resourceArgs(pos, verb(cmd))
	if err != nil {
		return r, "", err
	}
	if r.Name == "" || name == "" {
		return r, "", fmt.Errorf("%s needs a kind and a name: warren %s <kind> <name>", cmd, cmd)
	}
	return r, name, checkTargetNode(cmd, node)
}
