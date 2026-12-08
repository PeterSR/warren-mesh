package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/warren-mesh/warren-mesh/internal/daemon"
	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/mesh"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/go/version"
)

// views is one entry per command that shows a control API response. A test
// checks that every command in main.go that shows one is listed here and has
// a fixture in every mode.
var views = map[string]func(viewArgs) outView{
	"status":        func(viewArgs) outView { return statusView },
	"members":       func(viewArgs) outView { return membersView },
	"peers":         func(viewArgs) outView { return peersView },
	"get":           getView,
	"init":          func(viewArgs) outView { return initView },
	"join":          func(viewArgs) outView { return joinView },
	"leave":         func(viewArgs) outView { return leaveView },
	"clock reset":   func(viewArgs) outView { return clockResetView },
	"peers label":   peersLabelView,
	"endorse":       endorseView,
	"rollout skip":  rolloutSkipView,
	"gc":            func(viewArgs) outView { return gcView },
	"invite":        func(viewArgs) outView { return inviteView },
	"secret reveal": func(viewArgs) outView { return revealView },
	"version":       func(viewArgs) outView { return versionView },
	"apply":         func(viewArgs) outView { return changesView },
	"delete":        func(viewArgs) outView { return changesView },
	"stop":          func(viewArgs) outView { return changesView },
	"start":         func(viewArgs) outView { return changesView },
	"secret create": func(viewArgs) outView { return changesView },
}

// shortKey is the start of a member key, enough to tell one from another.
func shortKey(key string) string {
	k := strings.TrimPrefix(key, "ed25519:")
	if len(k) > 8 {
		k = k[:8]
	}
	return k
}

var statusView = outView{tables: true, text: textOf(func(d *doc, s daemon.Status) {
	d.kv("NODE", s.Node)
	d.wideKV("KEY", s.Key)
	d.kv("MESH", s.Mesh)
	d.kv("STATE", s.State)
	if s.Detail != "" {
		d.kv("DETAIL", s.Detail)
	}
	d.kv("MEMBERS", fmt.Sprint(s.Members))
	d.kv("GENERATION", fmt.Sprint(s.Generation))
	d.kv("SUPERVISOR", s.Supervisor)
	if s.Staged > 0 {
		d.kv("STAGED", plural(s.Staged, "object")+" waiting for init or join")
	}
	if len(s.StagedUnreadable) > 0 {
		d.kv("UNREADABLE", strings.Join(s.StagedUnreadable, ",")+" (staged, unreadable: warren delete Kind/name drops one)")
	}
	if len(s.StaleBy) > 0 {
		d.kv("STALE", plural(len(s.StaleBy), "object")+" deployed by a key the policy no longer accepts")
	}
	if len(s.NameConflicts) > 0 {
		var names []string
		for n := range s.NameConflicts {
			names = append(names, n)
		}
		slices.Sort(names)
		d.kv("CONFLICTS", strings.Join(names, ","))
	}
	if s.StateRegressed > 0 {
		d.kv("REGRESSED", plural(int(s.StateRegressed), "own version")+" overridden")
	}
	d.wideKV("STORE", fmt.Sprintf("%s of %s, %s, %d parked", humanBytes(s.Store.Bytes), humanBytes(s.Store.Limit), plural(s.Store.Versions, "version"), s.Store.Parked))

	if len(s.Links) > 0 {
		var ids []string
		for id := range s.Links {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		var rows [][]string
		for _, id := range ids {
			l := s.Links[id]
			rows = append(rows, []string{id, l.Program, yesNo(l.Up), l.Address, strings.Join(l.Capabilities, ","), l.Name, l.Note})
		}
		d.section("LINKS")
		d.table([]col{{"NAME", false}, {"PROGRAM", false}, {"UP", false}, {"ADDRESS", false}, {"CAPABILITIES", true}, {"ME", true}, {"NOTE", true}}, rows)
	}
	if len(s.Peers) > 0 {
		d.section("PEERS")
		d.table(peerCols(false), peerRows(s.Peers))
	}
	if len(s.Programs) > 0 {
		var rows [][]string
		for _, p := range s.Programs {
			state := p.State
			if !p.Enabled && state != "" {
				state += " (disabled)"
			}
			rows = append(rows, []string{p.Name, state, ageOf(p.Since), pidText(p.PID), fmt.Sprint(p.Restarts), p.Detail})
		}
		d.section("PROGRAMS")
		d.table([]col{{"NAME", false}, {"STATE", false}, {"AGE", false}, {"PID", true}, {"RESTARTS", true}, {"DETAIL", true}}, rows)
	}
	if len(s.Secrets) > 0 {
		var rows [][]string
		for _, e := range s.Secrets {
			rows = append(rows, []string{e.Program, e.Secret, e.From, e.State, e.As, e.OnChange, e.Epoch, e.Reason})
		}
		d.section("SECRETS")
		d.table([]col{{"PROGRAM", false}, {"SECRET", false}, {"FROM", false}, {"STATE", false},
			{"AS", true}, {"ONCHANGE", true}, {"EPOCH", true}, {"REASON", true}}, rows)
	}
	if len(s.Guards) > 0 {
		var rows [][]string
		for _, g := range s.Guards {
			rows = append(rows, []string{g.Kind, g.Subject, g.State, g.Reason, g.ReadyAt, g.ConfirmDeadline})
		}
		d.section("GUARDS")
		d.table([]col{{"KIND", false}, {"SUBJECT", false}, {"STATE", false}, {"REASON", false},
			{"READY AT", true}, {"CONFIRM BY", true}}, rows)
	}
	d.flush()
})}

func pidText(n int) string {
	if n == 0 {
		return ""
	}
	return fmt.Sprint(n)
}

// peerCols are the columns of a peers table: in status the labels are wide,
// in the peers command they are the point.
func peerCols(labelsShown bool) []col {
	return []col{{"NAME", false}, {"ACTIVE", false}, {"UP", false}, {"CLOCK", false}, {"LAST SEEN", false},
		{"LABELS", !labelsShown}, {"KEY", true}, {"OFFSET", true}, {"RTT", true}}
}

func peerRows(peers []daemon.PeerStatus) [][]string {
	var rows [][]string
	for _, p := range peers {
		active := yesNo(p.Active)
		if p.Left {
			active = "left"
		}
		rows = append(rows, []string{p.Name, active, yesNo(p.Up), p.Clock, ageOf(p.LastSeen), labelText(p.Labels), p.Key, p.Offset, p.RTT})
	}
	return rows
}

type membersResponse struct {
	Members []mesh.Member `json:"members"`
}

var membersView = outView{
	tables: true,
	text: textOf(func(d *doc, r membersResponse) {
		var rows [][]string
		for _, m := range r.Members {
			rows = append(rows, []string{m.Name, m.Key, yesNo(m.Active), yesNo(m.Left)})
		}
		d.table([]col{{"NAME", false}, {"KEY", false}, {"ACTIVE", false}, {"LEFT", false}}, rows)
	}),
	name: namesOf(func(r membersResponse) []string {
		var out []string
		for _, m := range r.Members {
			out = append(out, "member/"+memberName(m.Name, m.Key))
		}
		return out
	}),
}

// memberName is how a member is called: its name, else a short key.
func memberName(name, key string) string {
	if name != "" {
		return name
	}
	return shortKey(key)
}

type peersResponse struct {
	Peers []daemon.PeerStatus `json:"peers"`
}

var peersView = outView{
	tables: true,
	text: textOf(func(d *doc, r peersResponse) {
		d.table(peerCols(true), peerRows(r.Peers))
	}),
	name: namesOf(func(r peersResponse) []string {
		var out []string
		for _, p := range r.Peers {
			out = append(out, "peer/"+memberName(p.Name, p.Key))
		}
		return out
	}),
}

// objectsResponse is a get response with each object kept whole, so the
// printer columns of its kind can read it.
type objectsResponse struct {
	Objects []struct {
		Object     json.RawMessage `json:"object"`
		Digest     string          `json:"digest"`
		Signer     string          `json:"signer"`
		Seq        uint64          `json:"seq"`
		Generation uint64          `json:"generation"`
		Staged     bool            `json:"staged"`
		Request    bool            `json:"request"`
		Local      bool            `json:"local"`
	} `json:"objects"`
}

// objectHead is what every object has: the common columns read it.
type objectHead struct {
	Kind     string `json:"kind"`
	Metadata struct {
		Name    string `json:"name"`
		Created string `json:"created"`
	} `json:"metadata"`
}

func objectNames(r objectsResponse) []string {
	var out []string
	for _, o := range r.Objects {
		var h objectHead
		_ = json.Unmarshal(o.Object, &h)
		out = append(out, object.KindWord(h.Kind)+"/"+h.Metadata.Name)
	}
	return out
}

// getView is one generic table for every kind: the common columns, then the
// printer columns the kind's registry entry names (internal/object). A
// listing of several kinds, or of a kind that is not registered, has the
// common columns and a KIND.
func getView(a viewArgs) outView {
	return outView{
		tables: true,
		text: textOf(func(d *doc, r objectsResponse) {
			var members map[string]string
			if a.nodes != nil && len(r.Objects) > 0 {
				members = a.nodes()
			}
			heads := make([]objectHead, len(r.Objects))
			kinds := map[string]bool{}
			for i, o := range r.Objects {
				_ = json.Unmarshal(o.Object, &heads[i])
				kinds[heads[i].Kind] = true
			}
			// The columns are those of the kind asked for; a listing of
			// every kind, or of a kind with no entry, has the common ones.
			asked, _, _ := kindArgs(a.pos)
			if asked == "" && len(kinds) == 1 {
				asked = heads[0].Kind
			}
			p, single := object.PrintOf(asked)
			var own []object.PrinterColumn
			if single {
				own = p.Columns
			}
			cols := []col{{"NAME", false}, {"NODE", false}, {"GENERATION", false}, {"AGE", false}}
			if !single {
				cols = append([]col{{"KIND", false}}, cols...)
			}
			for _, c := range own {
				cols = append(cols, col{c.Header, c.Wide})
			}
			cols = append(cols, col{"SEQ", true}, col{"SIGNER", true}, col{"DIGEST", true}, col{"FLAGS", true})
			var rows [][]string
			for i, o := range r.Objects {
				node := ""
				if o.Signer != "" {
					node = members[o.Signer]
					if node == "" {
						node = shortKey(o.Signer)
					}
				}
				objAge := ""
				if t, err := hlc.Parse(heads[i].Metadata.Created); err == nil && t.Wall > 0 {
					objAge = relAge(time.Unix(0, t.Wall))
				}
				gen, seq := "", ""
				if o.Generation != 0 {
					gen = fmt.Sprint(o.Generation)
				}
				if o.Seq != 0 {
					seq = fmt.Sprint(o.Seq)
				}
				var flags []string
				for _, f := range []struct {
					on   bool
					name string
				}{{o.Staged, "staged"}, {o.Request, "request"}, {o.Local, "local"}} {
					if f.on {
						flags = append(flags, f.name)
					}
				}
				row := []string{}
				if !single {
					row = append(row, heads[i].Kind)
				}
				row = append(row, heads[i].Metadata.Name, node, gen, objAge)
				var obj any
				obj, _ = decodeJSON(o.Object)
				for _, c := range own {
					row = append(row, columnValue(obj, c))
				}
				row = append(row, seq, o.Signer, shortDigest(o.Digest), strings.Join(flags, ","))
				rows = append(rows, row)
			}
			d.table(cols, rows)
		}),
		name: namesOf(objectNames),
		modes: map[string]func(io.Writer, []byte) error{
			// manifest is one document per object, as apply -f takes them
			// back; -o yaml is the whole answer, as -o json is.
			modeManifest: func(w io.Writer, raw []byte) error { return manifestDocs(w, raw) },
		},
	}
}

// columnValue reads a printer column's path out of a decoded object and
// shows it by the column's type; a value that is not there is "".
func columnValue(obj any, c object.PrinterColumn) string {
	if s := columnText(obj, c); s != "" {
		return s
	}
	return c.Default
}

func columnText(obj any, c object.PrinterColumn) string {
	v := obj
	for _, step := range strings.Split(strings.TrimPrefix(c.Path, "."), ".") {
		m, ok := v.(map[string]any)
		if !ok {
			return ""
		}
		if v, ok = m[step]; !ok {
			return ""
		}
	}
	switch c.Type {
	case object.ColBool:
		if b, ok := v.(bool); ok {
			return yesNo(b)
		}
	case object.ColCount:
		switch x := v.(type) {
		case []any:
			return fmt.Sprint(len(x))
		case map[string]any:
			return fmt.Sprint(len(x))
		}
	case object.ColList:
		if l, ok := v.([]any); ok {
			var out []string
			for _, e := range l {
				out = append(out, fmt.Sprint(e))
			}
			return strings.Join(out, ",")
		}
	case object.ColMap:
		if m, ok := v.(map[string]any); ok {
			var out []string
			for k, e := range m {
				out = append(out, k+"="+fmt.Sprint(e))
			}
			slices.Sort(out)
			return strings.Join(out, ",")
		}
	case object.ColAge:
		s, _ := v.(string)
		if t, err := time.Parse(time.RFC3339, s); err == nil {
			return relAge(t)
		}
		if t, err := hlc.Parse(s); err == nil && t.Wall > 0 {
			return relAge(time.Unix(0, t.Wall))
		}
	default:
		switch x := v.(type) {
		case string:
			return x
		case bool:
			return yesNo(x)
		case json.Number:
			return string(x)
		}
	}
	return ""
}

func shortDigest(d string) string {
	d = strings.TrimPrefix(d, "sha256:")
	if len(d) > 12 {
		d = d[:12]
	}
	return d
}

// one-line views: the response says what happened.

func lineView(f func(a viewArgs, raw []byte) (string, error), name func(a viewArgs, raw []byte) ([]string, error), a viewArgs) outView {
	v := outView{text: func(d *doc, raw []byte) error {
		s, err := f(a, raw)
		if err != nil {
			return err
		}
		d.line(s)
		return nil
	}}
	if name != nil {
		v.name = func(raw []byte) ([]string, error) { return name(a, raw) }
	}
	return v
}

type meshNode struct {
	Mesh string `json:"mesh"`
	Node string `json:"node"`
	Key  string `json:"key"`
}

var initView = lineView(func(_ viewArgs, raw []byte) (string, error) {
	var r meshNode
	if err := json.Unmarshal(raw, &r); err != nil {
		return "", err
	}
	return fmt.Sprintf("node %s started mesh %s", r.Node, r.Mesh), nil
}, func(_ viewArgs, raw []byte) ([]string, error) {
	var r meshNode
	err := json.Unmarshal(raw, &r)
	return []string{"mesh/" + r.Mesh}, err
}, viewArgs{})

var joinView = lineView(func(_ viewArgs, raw []byte) (string, error) {
	var r meshNode
	if err := json.Unmarshal(raw, &r); err != nil {
		return "", err
	}
	return fmt.Sprintf("node %s joined mesh %s", r.Node, r.Mesh), nil
}, func(_ viewArgs, raw []byte) ([]string, error) {
	var r meshNode
	err := json.Unmarshal(raw, &r)
	return []string{"mesh/" + r.Mesh}, err
}, viewArgs{})

// sentence shows the one string a response carries (leave, clock reset).
func sentence(key string) outView {
	return lineView(func(_ viewArgs, raw []byte) (string, error) {
		var r map[string]string
		if err := json.Unmarshal(raw, &r); err != nil {
			return "", err
		}
		return r[key], nil
	}, nil, viewArgs{})
}

var (
	leaveView      = sentence("left")
	clockResetView = sentence("clock")
)

func peersLabelView(a viewArgs) outView {
	target := ""
	if len(a.pos) > 0 {
		target = a.pos[0]
	}
	return lineView(func(_ viewArgs, raw []byte) (string, error) {
		var r struct {
			Labels map[string]string `json:"labels"`
		}
		if err := json.Unmarshal(raw, &r); err != nil {
			return "", err
		}
		if len(r.Labels) == 0 {
			return fmt.Sprintf("peer %s labels cleared", target), nil
		}
		return fmt.Sprintf("peer %s labelled %s", target, labelText(r.Labels)), nil
	}, func(_ viewArgs, raw []byte) ([]string, error) {
		return []string{"peer/" + target}, nil
	}, a)
}

// changeResult is one object's outcome, as the change calls answer.
type changeResult struct {
	Kind       string `json:"kind"`
	Name       string `json:"name"`
	Outcome    string `json:"outcome"`
	Reason     string `json:"reason"`
	Digest     string `json:"digest"`
	Generation uint64 `json:"generation"`
	Guard      string `json:"guard"`
}

// tookEffect is true for a change that was made: committed (and not rolled
// back by its guard), staged, or an unreadable staged object dropped.
func (c changeResult) tookEffect() bool {
	return (c.Outcome == "committed" || c.Outcome == "staged" || c.Outcome == "dropped") && c.Guard != "rolled-back"
}

// failed is true for a change that was not made and is not simply already so.
func (c changeResult) failed() bool { return !c.tookEffect() && c.Outcome != "unchanged" }

// outcomeTail words what is not the plain success of a one-object change.
func outcomeTail(c changeResult) string {
	var parts []string
	if c.Outcome != "" && c.Outcome != "committed" {
		parts = append(parts, c.Outcome)
	}
	if c.Reason != "" {
		parts = append(parts, c.Reason)
	}
	if c.Generation != 0 {
		parts = append(parts, fmt.Sprintf("generation %d", c.Generation))
	}
	if len(parts) == 0 {
		return ""
	}
	return " (" + strings.Join(parts, ", ") + ")"
}

func endorseView(a viewArgs) outView {
	subject, claim, revoke := "", "", false
	if len(a.pos) >= 2 {
		subject, claim, revoke = a.pos[0], a.pos[1], len(a.pos) == 3
	}
	return lineView(func(_ viewArgs, raw []byte) (string, error) {
		var c changeResult
		if err := json.Unmarshal(raw, &c); err != nil {
			return "", err
		}
		if revoke {
			return fmt.Sprintf("endorsement of %s as %s revoked%s", subject, claim, outcomeTail(c)), nil
		}
		return fmt.Sprintf("%s endorsed as %s%s", subject, claim, outcomeTail(c)), nil
	}, func(_ viewArgs, raw []byte) ([]string, error) {
		var c changeResult
		err := json.Unmarshal(raw, &c)
		return []string{object.KindWord(c.Kind) + "/" + c.Name}, err
	}, a)
}

func rolloutSkipView(a viewArgs) outView {
	rollout, node := "", ""
	if len(a.pos) == 2 {
		rollout, node = a.pos[0], a.pos[1]
	}
	return lineView(func(_ viewArgs, raw []byte) (string, error) {
		var c changeResult
		if err := json.Unmarshal(raw, &c); err != nil {
			return "", err
		}
		return fmt.Sprintf("rollout %s continues past %s%s", rollout, node, outcomeTail(c)), nil
	}, func(_ viewArgs, raw []byte) ([]string, error) {
		var c changeResult
		err := json.Unmarshal(raw, &c)
		return []string{object.KindWord(c.Kind) + "/" + c.Name}, err
	}, a)
}

var gcView = lineView(func(_ viewArgs, raw []byte) (string, error) {
	var r daemon.GCResult
	if err := json.Unmarshal(raw, &r); err != nil {
		return "", err
	}
	n := len(r.Bundles) + len(r.Artifacts)
	if n == 0 {
		return fmt.Sprintf("gc removed nothing, kept %d", r.Kept), nil
	}
	return fmt.Sprintf("gc removed %s (%s, %s), freed %s, kept %d", plural(n, "object"),
		plural(len(r.Bundles), "bundle"), plural(len(r.Artifacts), "artifact"), humanBytes(r.Bytes), r.Kept), nil
}, func(_ viewArgs, raw []byte) ([]string, error) {
	var r daemon.GCResult
	if err := json.Unmarshal(raw, &r); err != nil {
		return nil, err
	}
	var out []string
	for _, b := range r.Bundles {
		out = append(out, "bundle/"+b)
	}
	for _, x := range r.Artifacts {
		out = append(out, "artifact/"+x)
	}
	return out, nil
}, viewArgs{})

var inviteView = lineView(func(_ viewArgs, raw []byte) (string, error) {
	var r struct {
		Code string `json:"code"`
	}
	err := json.Unmarshal(raw, &r)
	return r.Code, err
}, nil, viewArgs{})

var versionView = lineView(func(_ viewArgs, raw []byte) (string, error) {
	var r struct {
		Version string `json:"version"`
	}
	err := json.Unmarshal(raw, &r)
	return r.Version, err
}, nil, viewArgs{})

// versionJSON is the response of warren version, for the layer.
func versionJSON() []byte {
	raw, _ := json.Marshal(map[string]string{"version": version.Version})
	return raw
}

// changesResponse is what apply, delete, stop, start and secret create answer.
type changesResponse struct {
	Changes []changeResult `json:"changes"`
	Stopped string         `json:"stopped"`
}

var changesView = outView{
	text: textOf(func(d *doc, r changesResponse) {
		for _, c := range r.Changes {
			line := changeLine(c.Kind, c.Name, c.Outcome, c.Reason, c.Generation)
			if d.wide {
				if c.Digest != "" {
					line += " " + c.Digest
				}
				if c.Guard != "" {
					line += " guard " + c.Guard
				}
			}
			d.line(line)
		}
	}),
	// -o name lists the objects that took effect, so a list of names is not
	// read as success for an object that was refused.
	name: namesOf(func(r changesResponse) []string {
		var out []string
		for _, c := range r.Changes {
			if c.tookEffect() {
				out = append(out, object.KindWord(c.Kind)+"/"+c.Name)
			}
		}
		return out
	}),
}

// revealResponse is the response of secret reveal, as it is shown: text
// values by name, binary values by name and bytes.
type revealResponse struct {
	Name   string            `json:"name"`
	From   string            `json:"from"`
	Epoch  string            `json:"epoch"`
	Data   map[string]string `json:"data"`
	Binary map[string][]byte `json:"binary"`
}

var revealView = outView{tables: true, text: textOf(func(d *doc, r revealResponse) {
	d.kv("NAME", r.Name)
	d.kv("FROM", r.From)
	d.kv("EPOCH", r.Epoch)
	var keys []string
	for k := range r.Data {
		keys = append(keys, k)
	}
	for k := range r.Binary {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var rows [][]string
	for _, k := range keys {
		if v, ok := r.Data[k]; ok {
			// A value the table would change (lines joined, spaces trimmed,
			// something dropped) is not shown as if it were the value.
			if cell(v) != v {
				v = placeholder(fmt.Sprintf("<text, %d bytes, %s>", len(v), plural(strings.Count(v, "\n")+1, "line")))
			}
			rows = append(rows, []string{k, v})
		} else {
			rows = append(rows, []string{k, placeholder(fmt.Sprintf("<binary, %d bytes>", len(r.Binary[k])))})
		}
	}
	if len(rows) > 0 {
		d.section("DATA")
		d.table([]col{{"NAME", false}, {"VALUE", false}}, rows)
	}
	d.flush()
})}

// revealJSON is the JSON of a reveal as it was always shown: the values that
// are text as strings, the others as base64 under binary.
func revealJSON(name, from, epoch string, data map[string][]byte) []byte {
	out := map[string]any{"name": name, "from": from, "epoch": epoch}
	text, binary := map[string]string{}, map[string][]byte{}
	for k, v := range data {
		if utf8.Valid(v) {
			text[k] = string(v)
		} else {
			binary[k] = v
		}
	}
	out["data"] = text
	if len(binary) > 0 {
		out["binary"] = binary
	}
	raw, _ := json.Marshal(out)
	return bytes.TrimSpace(raw)
}

// kindArgs reads the kind and name words of get and delete: a kind (any
// spelling the registry knows), then a name, or kind/name in one word. A
// kind word nobody knows is an error, not a query that finds nothing.
func kindArgs(pos []string) (kind, name string, err error) {
	if len(pos) == 0 {
		return "", "", nil
	}
	word := pos[0]
	rest := pos[1:]
	if w, n, ok := strings.Cut(word, "/"); ok {
		if n == "" {
			return "", "", fmt.Errorf("%q: kind/name needs a name", word)
		}
		if len(rest) > 0 {
			return "", "", fmt.Errorf("%q is kind/name: give nothing after it", word)
		}
		word, rest = w, []string{n}
	}
	if len(rest) > 1 {
		return "", "", fmt.Errorf("too many arguments: a kind and a name")
	}
	kind, ok := object.ResolveKind(word)
	if !ok {
		return "", "", fmt.Errorf("unknown kind %q (programs, services, links, nodes, secrets, ...: see warren --help)", word)
	}
	if len(rest) == 1 {
		name = rest[0]
	}
	return kind, name, nil
}

// deleteRefs reads what delete is given: a kind and a name, or one or more
// kind/name words.
func deleteRefs(pos []string) ([]map[string]string, error) {
	var refs []map[string]string
	if len(pos) > 0 && strings.Contains(pos[0], "/") {
		for _, w := range pos {
			kind, name, err := kindArgs([]string{w})
			if err != nil {
				return nil, err
			}
			if name == "" {
				return nil, fmt.Errorf("%q: kind/name needs a name", w)
			}
			refs = append(refs, map[string]string{"kind": kind, "name": name})
		}
		return refs, nil
	}
	kind, name, err := kindArgs(pos)
	if err != nil {
		return nil, err
	}
	if kind == "" || name == "" {
		return nil, fmt.Errorf("delete needs <kind> <name>, <kind>/<name>..., -f <file> or --by <key>")
	}
	return []map[string]string{{"kind": kind, "name": name}}, nil
}
