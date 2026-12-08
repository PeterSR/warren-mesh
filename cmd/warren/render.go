package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"
	"unicode"

	"go.yaml.in/yaml/v3"

	"github.com/warren-mesh/warren-mesh/internal/termsafe"
)

// The output layer. Every command that prints a control API response gives
// its response to an outView, and the outView says how it reads in each mode. The
// layer owns what is the same for all of them: the -o flag, JSON and YAML
// (written once, from the raw response), the tables (aligned by display
// width, upper case headers, <none> for empty, ages like 5m) and the
// cleaning of text another host chose. A testlint rule keeps renderJSON,
// toYAML, json.MarshalIndent and yaml.Marshal in this file.

// The -o modes.
const (
	modeText     = "text"
	modeWide     = "wide"
	modeJSON     = "json"
	modeYAML     = "yaml"
	modeName     = "name"
	modeManifest = "manifest"
)

// outputOpts is what -o and --no-headers asked for.
type outputOpts struct {
	mode      string
	noHeaders bool
}

// now is the clock of ages, a variable so a test can fix it.
var now = time.Now

// viewArgs is what an outView may need beyond the response: the positional
// arguments of the command, and (for get) a way to ask the node for member
// names, called only by the renderers that show them.
type viewArgs struct {
	pos   []string
	nodes func() map[string]string
}

// outView is how one command's response is shown.
type outView struct {
	// text writes the text form; d.wide says the wide one is asked for.
	text func(d *doc, raw []byte) error
	// name lists one kind/name per line; nil when the command has none.
	name func(raw []byte) ([]string, error)
	// tables says the text has tables, which --no-headers applies to.
	tables bool
	// modes adds modes (manifest) or replaces the generic yaml of a
	// command that shows it another way.
	modes map[string]func(w io.Writer, raw []byte) error
}

// allowed lists the modes the outView takes, in the order they are told.
func (v outView) allowed() []string {
	out := []string{modeText, modeWide, modeJSON, modeYAML}
	if v.name != nil {
		out = append(out, modeName)
	}
	for m := range v.modes {
		if !slices.Contains(out, m) {
			out = append(out, m)
		}
	}
	slices.Sort(out[4:])
	return out
}

// check refuses a mode the command does not take. It runs before any call, so
// a refused mode never performs a change.
func (v outView) check(cmd, mode string) error {
	if slices.Contains(v.allowed(), mode) {
		return nil
	}
	if !slices.Contains([]string{modeText, modeWide, modeJSON, modeYAML, modeName, modeManifest}, mode) {
		return fmt.Errorf("unknown output mode %q (use %s)", mode, strings.Join(v.allowed(), ", "))
	}
	return fmt.Errorf("-o %s is not available for %s (use %s)", mode, cmd, strings.Join(v.allowed(), ", "))
}

// checkHeaders refuses --no-headers where nothing would use it: a mode with no
// tables, or a command with none.
func (v outView) checkHeaders(cmd, mode string, noHeaders bool) error {
	if noHeaders && (!v.tables || (mode != modeText && mode != modeWide)) {
		return fmt.Errorf("--no-headers applies to the tables of text and wide output, which %s -o %s has none of", cmd, mode)
	}
	return nil
}

// write shows raw, the response, in the asked mode. What it writes is clean
// whatever the response held.
func (v outView) write(w io.Writer, o outputOpts, raw []byte) error {
	if f, ok := v.modes[o.mode]; ok {
		return f(w, raw)
	}
	switch o.mode {
	case modeText, modeWide:
		d := &doc{wide: o.mode == modeWide, noHeaders: o.noHeaders}
		if err := v.text(d, raw); err != nil {
			return err
		}
		d.flush()
		_, err := io.WriteString(w, termsafe.Clean(d.buf.String()))
		return err
	case modeJSON:
		x, err := decodeJSON(raw)
		if err != nil {
			return err
		}
		if x == nil {
			return nil
		}
		_, err = io.WriteString(w, renderJSON(x)+"\n")
		return err
	case modeYAML:
		y, err := toYAML(raw)
		if err != nil {
			return err
		}
		_, err = w.Write(y)
		return err
	case modeName:
		if v.name == nil {
			return errors.New("no name output")
		}
		lines, err := v.name(raw)
		if err != nil {
			return err
		}
		var b strings.Builder
		for _, l := range lines {
			b.WriteString(termsafe.Line(l) + "\n")
		}
		_, err = io.WriteString(w, b.String())
		return err
	}
	return fmt.Errorf("unknown output mode %q", o.mode)
}

// textOf makes the text renderer of a response of type T.
func textOf[T any](f func(d *doc, v T)) func(d *doc, raw []byte) error {
	return func(d *doc, raw []byte) error {
		var v T
		if err := json.Unmarshal(raw, &v); err != nil {
			return err
		}
		f(d, v)
		return nil
	}
}

// namesOf makes the name renderer of a response of type T.
func namesOf[T any](f func(v T) []string) func(raw []byte) ([]string, error) {
	return func(raw []byte) ([]string, error) {
		var v T
		if err := json.Unmarshal(raw, &v); err != nil {
			return nil, err
		}
		return f(v), nil
	}
}

// doc builds the text of one response.
type doc struct {
	wide, noHeaders bool
	buf             bytes.Buffer
	kvs             []kvPair
}

type kvPair struct{ key, value string }

// col is a table column. A wide column shows only with -o wide.
type col struct {
	head string
	wide bool
}

// cell makes a value one clean line, or <none>.
func cell(s string) string {
	if rest, ok := strings.CutPrefix(s, placeholderTag); ok {
		return rest // a placeholder of the layer or a view, see placeholder
	}
	s = strings.Map(func(r rune) rune {
		if unicode.IsSpace(r) {
			return ' ' // a no break or ideographic space is a space, not nothing
		}
		return r
	}, s)
	s = strings.Join(strings.Fields(strings.Map(blankToSpace, termsafe.Line(s))), " ")
	switch {
	case s == "":
		return "<none>"
	case looksLikePlaceholder(strings.TrimLeft(s, `\`)):
		// A value written like a placeholder is not one, and a value that
		// is already escaped is escaped once more, so no two values show alike.
		return `\` + s
	}
	return s
}

func looksLikePlaceholder(s string) bool {
	return strings.HasPrefix(s, "<") && strings.HasSuffix(s, ">")
}

// placeholderTag marks a value as one of the layer's own placeholders, which
// cell leaves as it is. It is random for each run, so text from another host
// cannot carry it.
var placeholderTag = func() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return "ph" + hex.EncodeToString(b[:]) + ":"
}()

// placeholder is a view's own note in a cell (<binary, 5 bytes>), shown as
// written. A value from another host that only looks like one gets a
// backslash in front.
func placeholder(s string) string { return placeholderTag + s }

// blankToSpace makes the printable characters that draw as blanks (braille
// blank, Hangul fillers) the spaces they look like, so they cannot fake a gap
// between columns.
func blankToSpace(r rune) rune {
	switch r {
	case '\u2800', '\u3164', '\uFFA0', '\u115F', '\u1160':
		return ' '
	}
	return r
}

// kv adds a line to the key and value block, which is written by flush (or
// by the next section or table).
func (d *doc) kv(key, value string) { d.kvs = append(d.kvs, kvPair{key, cell(value)}) }

// wideKV is kv for a line only -o wide shows.
func (d *doc) wideKV(key, value string) {
	if d.wide {
		d.kv(key, value)
	}
}

// flush writes the pending key and value lines, the values aligned.
func (d *doc) flush() {
	w := 0
	for _, p := range d.kvs {
		w = max(w, displayWidth(p.key)+1)
	}
	for _, p := range d.kvs {
		d.buf.WriteString(p.key + ":" + strings.Repeat(" ", w-displayWidth(p.key)-1+2) + p.value + "\n")
	}
	d.kvs = nil
}

// section starts a titled part: a blank line (unless first) and the title.
func (d *doc) section(title string) {
	d.flush()
	if d.buf.Len() > 0 {
		d.buf.WriteByte('\n')
	}
	d.buf.WriteString(termsafe.Line(title) + "\n")
}

// line writes one line of text as it is told.
func (d *doc) line(s string) {
	d.flush()
	d.buf.WriteString(termsafe.Line(s) + "\n")
}

// table writes rows (one value per column, wide ones too) under the headers
// of the columns shown. Columns are aligned by display width with three
// spaces between them; the last has no padding.
func (d *doc) table(cols []col, rows [][]string) {
	d.flush()
	var show []int
	for i, c := range cols {
		if !c.wide || d.wide {
			show = append(show, i)
		}
	}
	var grid [][]string
	if !d.noHeaders {
		var h []string
		for _, i := range show {
			h = append(h, cols[i].head)
		}
		grid = append(grid, h)
	}
	for _, r := range rows {
		if len(r) != len(cols) {
			panic(fmt.Sprintf("table row has %d values for %d columns: %q", len(r), len(cols), r))
		}
		var line []string
		for _, i := range show {
			line = append(line, cell(r[i]))
		}
		grid = append(grid, line)
	}
	widths := make([]int, len(show))
	for _, r := range grid {
		for i, c := range r {
			widths[i] = max(widths[i], displayWidth(c))
		}
	}
	for _, r := range grid {
		var b strings.Builder
		for i, c := range r {
			b.WriteString(c)
			if i < len(r)-1 {
				b.WriteString(strings.Repeat(" ", widths[i]-displayWidth(c)+3))
			}
		}
		d.buf.WriteString(b.String() + "\n")
	}
}

// displayWidth is how many terminal columns s takes: wide (East Asian and
// emoji) characters take two, combining marks none.
func displayWidth(s string) int {
	n, last := 0, 0
	for _, c := range s {
		switch {
		case c == 0xFE0F:
			// emoji presentation: a narrow symbol before it is drawn wide
			if last == 1 {
				n++
				last = 2
			}
		case unicode.In(c, unicode.Mn, unicode.Me, unicode.Cf):
		case wideRune(c):
			n += 2
			last = 2
		default:
			n++
			last = 1
		}
	}
	return n
}

// wideRanges are the characters that may take two columns. They err wide: a
// character counted too narrow would let a cell push its neighbours to the
// right and pass for another column, a character counted too wide only adds
// padding.
var wideRanges = [][2]rune{
	{0x1100, 0x115F}, {0x231A, 0x231B}, {0x2329, 0x232A}, {0x23E9, 0x23F3}, {0x25FD, 0x25FE},
	{0x2600, 0x27BF}, {0x2B1B, 0x2B1C}, {0x2B50, 0x2B50}, {0x2B55, 0x2B55},
	{0x2E80, 0x303E}, {0x3041, 0xA4CF}, {0xA960, 0xA97F}, {0xAC00, 0xD7A3}, {0xF900, 0xFAFF},
	{0xFE10, 0xFE19}, {0xFE30, 0xFE6F}, {0xFF00, 0xFF60}, {0xFFE0, 0xFFE6},
	{0x16FE0, 0x18CFF}, {0x1AFF0, 0x1B2FF}, {0x1F000, 0x1FAFF}, {0x20000, 0x3FFFD},
}

func wideRune(r rune) bool {
	for _, w := range wideRanges {
		if r >= w[0] && r <= w[1] {
			return true
		}
	}
	return false
}

// relAge words how long ago t was: 12s, 5m, 3h, 2d. A time in the future (a
// clock that differs) is 0s.
func relAge(t time.Time) string {
	d := now().Sub(t)
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds", max(0, int(d/time.Second)))
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d/time.Minute))
	case d < 24*time.Hour:
		return fmt.Sprintf("%dh", int(d/time.Hour))
	}
	return fmt.Sprintf("%dd", int(d/(24*time.Hour)))
}

// ageOf is relAge of an RFC 3339 time, "" when there is none or it is unreadable.
func ageOf(rfc3339 string) string {
	t, err := time.Parse(time.RFC3339, rfc3339)
	if err != nil {
		return ""
	}
	return relAge(t)
}

// humanBytes words a size: 512 B, 1.5 KiB, 3.0 MiB.
func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	f, i := float64(n)/unit, 0
	for f >= unit && i < 3 {
		f /= unit
		i++
	}
	return fmt.Sprintf("%.1f %ciB", f, "KMGT"[i])
}

// yesNo is how a table shows a boolean.
func yesNo(b bool) string {
	if b {
		return "yes"
	}
	return "no"
}

// labelText is sorted k=v pairs, comma separated.
func labelText(m map[string]string) string {
	var out []string
	for k, v := range m {
		out = append(out, k+"="+v)
	}
	slices.Sort(out)
	return strings.Join(out, ",")
}

// plural words a count: "1 object", "3 objects".
func plural(n int, one string) string {
	if n == 1 {
		return fmt.Sprintf("1 %s", one)
	}
	return fmt.Sprintf("%d %ss", n, one)
}

// renderJSON indents v for the terminal. JSON escapes the C0 controls but
// not C1 or bidi characters, and the values may come from a remote host: they
// are written as \u escapes, so the output still parses to the same value.
func renderJSON(v any) string {
	b, _ := json.MarshalIndent(v, "", "  ") // termsafe:ok escaped on the next line
	return termsafe.EscapeJSON(string(b))
}

// decodeJSON reads JSON with its numbers kept as written (json.Number): a
// number is never rounded or rewritten on its way to the terminal.
func decodeJSON(raw []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New("unexpected data after the JSON value")
	}
	return v, nil
}

// yamlEmit writes the YAML; a variable so a test can make it write wrongly.
var yamlEmit = yaml.Marshal

// errYAMLUnfaithful is what a document that would not read back as it was
// given is refused with.
var errYAMLUnfaithful = errors.New("the answer holds text YAML cannot show faithfully: use -o json")

// toYAML renders a JSON value as a YAML document for the terminal. It never
// changes a value. Numbers are written as they were received. A string that
// terminal cleaning would alter (zero width and bidi characters, which YAML
// writes as they are, and the like) is written as a double quoted scalar with
// \u and \U escapes, so the document says the same and holds nothing a
// terminal acts on. As a last check the document is read back and compared
// with the input: if they differ, nothing is printed.
func toYAML(raw json.RawMessage) ([]byte, error) {
	v, err := decodeJSON(raw)
	if err != nil {
		return nil, err
	}
	// The stand-in for an escaped string is chosen not to occur in any
	// string or key of the answer.
	var all strings.Builder
	collectStrings(v, &all)
	prefix := "wyesc"
	for strings.Contains(all.String(), prefix) {
		prefix += "x"
	}
	var escaped []string
	token := func(s string) string {
		escaped = append(escaped, s)
		return fmt.Sprintf("%s%dz", prefix, len(escaped)-1)
	}
	b, err := yamlEmit(tokenize(v, token))
	if err != nil {
		return nil, err
	}
	text := string(b)
	for i, s := range escaped {
		text = strings.ReplaceAll(text, fmt.Sprintf("%s%dz", prefix, i), yamlQuoted(s))
	}
	text = termsafe.Clean(text)
	var doc yaml.Node
	if err := yaml.Unmarshal([]byte(text), &doc); err != nil {
		return nil, errYAMLUnfaithful
	}
	back, ok := nodeValue(&doc)
	if !ok || !sameJSON(v, back) {
		return nil, errYAMLUnfaithful
	}
	return []byte(text), nil
}

// collectStrings gathers every string and key of v.
func collectStrings(v any, b *strings.Builder) {
	switch x := v.(type) {
	case string:
		b.WriteString(x)
		b.WriteByte(0)
	case []any:
		for _, e := range x {
			collectStrings(e, b)
		}
	case map[string]any:
		for k, e := range x {
			b.WriteString(k)
			b.WriteByte(0)
			collectStrings(e, b)
		}
	}
}

// nodeValue reads a parsed YAML document as a JSON value, numbers as the text
// written. ok is false for anything JSON cannot say.
func nodeValue(n *yaml.Node) (any, bool) {
	switch n.Kind {
	case yaml.DocumentNode:
		if len(n.Content) != 1 {
			return nil, false
		}
		return nodeValue(n.Content[0])
	case yaml.MappingNode:
		out := map[string]any{}
		for i := 0; i+1 < len(n.Content); i += 2 {
			k, v := n.Content[i], n.Content[i+1]
			if k.Kind != yaml.ScalarNode || k.ShortTag() != "!!str" {
				return nil, false
			}
			val, ok := nodeValue(v)
			if _, dup := out[k.Value]; !ok || dup {
				return nil, false
			}
			out[k.Value] = val
		}
		return out, true
	case yaml.SequenceNode:
		out := make([]any, 0, len(n.Content))
		for _, c := range n.Content {
			val, ok := nodeValue(c)
			if !ok {
				return nil, false
			}
			out = append(out, val)
		}
		return out, true
	case yaml.ScalarNode:
		switch n.ShortTag() {
		case "!!str":
			if plainNumber(n) {
				return json.Number(n.Value), true
			}
			return n.Value, true
		case "!!int", "!!float":
			return json.Number(n.Value), true
		case "!!bool":
			return n.Value == "true", n.Value == "true" || n.Value == "false"
		case "!!null":
			return nil, true
		}
	}
	return nil, false
}

// tokenize replaces each string (and key) that cleaning would change with a
// plain token that stands for it.
func tokenize(v any, token func(string) string) any {
	switch x := v.(type) {
	case json.Number:
		// No tag: the number is a plain scalar as received, which apply -f
		// reads back as it is.
		return &yaml.Node{Kind: yaml.ScalarNode, Value: string(x)}
	case string:
		if needsQuoting(x) {
			return token(x)
		}
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = tokenize(e, token)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			if needsQuoting(k) {
				k = token(k)
			}
			out[k] = tokenize(e, token)
		}
		return out
	}
	return v
}

// needsQuoting reports whether a string must be written as an escaped
// scalar: cleaning would change it, or the YAML writer would not give it back
// as it is.
func needsQuoting(s string) bool {
	if termsafe.Clean(s) != s {
		return true
	}
	b, err := yaml.Marshal(s)
	var back string
	if err != nil || yaml.Unmarshal(b, &back) != nil || back != s {
		return true
	}
	// A string that reads as a number to a reader (such as "1e400", which
	// the YAML library leaves plain because it is no float it can hold) is
	// quoted, so a plain scalar like that is always the number.
	return strings.TrimSpace(string(b)) == s && jsonNumber.MatchString(s)
}

// plainNumber is true for an unquoted scalar written as a JSON number, which
// the YAML library may take for a string (1e400 is too big for a float64):
// it is the number as written.
func plainNumber(n *yaml.Node) bool {
	return n.Kind == yaml.ScalarNode && n.Style == 0 && n.ShortTag() == "!!str" && jsonNumber.MatchString(n.Value)
}

// yamlQuoted writes s as a YAML double quoted scalar: ASCII as it is, the
// rest as \u or \U escapes.
func yamlQuoted(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, c := range s {
		switch {
		case c == '"' || c == '\\':
			b.WriteByte('\\')
			b.WriteRune(c)
		case c == '\n':
			b.WriteString(`\n`)
		case c == '\t':
			b.WriteString(`\t`)
		case c >= 0x20 && c < 0x7f:
			b.WriteRune(c)
		case c < 0x10000:
			fmt.Fprintf(&b, `\u%04X`, c)
		default:
			fmt.Fprintf(&b, `\U%08X`, c)
		}
	}
	b.WriteByte('"')
	return b.String()
}

// sameJSON reports whether two decoded values say the same, numbers
// included (YAML reads 7 as an int, JSON as a float).
func sameJSON(a, b any) bool {
	x, err1 := json.Marshal(a)
	y, err2 := json.Marshal(b)
	return err1 == nil && err2 == nil && bytes.Equal(x, y)
}

// objectYAML is one object as a YAML document for the terminal or an editor:
// as it is stored, or as a manifest (what apply -f takes back). It is the
// one place an object is written as YAML.
func objectYAML(obj json.RawMessage, manifest bool) ([]byte, error) {
	if manifest {
		m, err := manifestOf(obj)
		if err != nil {
			return nil, err
		}
		if obj, err = json.Marshal(m); err != nil {
			return nil, err
		}
	}
	return toYAML(obj)
}

// manifestDocs writes each object of a get response as a manifest, one YAML
// document each, as apply -f takes them back.
func manifestDocs(w io.Writer, raw []byte) error {
	var res struct {
		Objects []struct {
			Object json.RawMessage `json:"object"`
		} `json:"objects"`
	}
	if err := json.Unmarshal(raw, &res); err != nil {
		return err
	}
	for _, o := range res.Objects {
		y, err := objectYAML(o.Object, true)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(w, "---\n%s", y); err != nil {
			return err
		}
	}
	return nil
}

// show makes the call and shows its response through the command's view.
// A mode the view does not take is refused before the call is made.
func (c *client) show(cmd string, a viewArgs, method, path string, body any) []byte {
	var raw json.RawMessage
	c.do(method, path, body, &raw)
	c.render(cmd, a, raw)
	return raw
}

// render shows a response through the command's view, on standard output
// (or the client's writer, for a test).
func (c *client) render(cmd string, a viewArgs, raw []byte) {
	v := views[cmd](a)
	w := c.w
	if w == nil {
		w = termOut()
	}
	if err := v.write(w, c.out, raw); err != nil {
		die(err)
	}
}

// memberNames maps member keys to names, for the tables that show a node.
// It is best effort: a table falls back to short keys.
func (c *client) memberNames() map[string]string {
	var res membersResponse
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if c.call(ctx, "GET", "/v1/control/members", nil, &res) != nil {
		return nil
	}
	out := map[string]string{}
	for _, m := range res.Members {
		if m.Name != "" {
			out[m.Key] = m.Name
		}
	}
	return out
}

// change sends a change and shows what each object came to, in the mode
// asked for. A change that stopped part way, or that was not made for an
// object (not accepted, stale base, held, rolled back by its guard, no
// decision), exits 1 after what was shown, whatever the mode.
func (c *client) change(cmd, path string, body any) {
	var res changesResponse
	raw := c.show(cmd, viewArgs{}, "POST", path, body)
	if json.Unmarshal(raw, &res) != nil {
		return
	}
	if err := changesError(res); err != nil {
		die(err)
	}
}

// changesError is what a change that was not made fails with: it stopped part
// way, or an object was not made (not accepted, stale base, held, rolled back
// by its guard, no decision). Nil when every object took effect or was
// already so. Shared by every command that applies, `add` included.
func changesError(res changesResponse) error {
	if res.Stopped != "" {
		return fmt.Errorf("stopped: %s", res.Stopped)
	}
	var failed []string
	for _, ch := range res.Changes {
		if ch.failed() {
			line := changeLine(ch.Kind, ch.Name, ch.Outcome, ch.Reason, ch.Generation)
			if ch.Guard != "" {
				line += " guard " + termsafe.Line(ch.Guard)
			}
			failed = append(failed, line)
		}
	}
	if len(failed) > 0 {
		return fmt.Errorf("not made: %s", strings.Join(failed, "; "))
	}
	return nil
}
