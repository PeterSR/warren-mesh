package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/warren-mesh/warren-mesh/internal/daemon"
)

var update = flag.Bool("update", false, "rewrite the golden files of testdata/render")

// fixedNow is the clock of every golden file: the fixtures' times are
// relative to it.
var fixedNow = time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

func useFixedClock(t *testing.T) {
	t.Helper()
	old := now
	now = func() time.Time { return fixedNow }
	t.Cleanup(func() { now = old })
}

// fixtures are the API responses of testdata/render, as key -> variant ->
// raw JSON. "peers label.hostile.json" is the key "peers label", variant
// "hostile"; "status.json" is the variant "".
func fixtures(t *testing.T) map[string]map[string][]byte {
	t.Helper()
	files, err := filepath.Glob("testdata/render/*.json")
	if err != nil || len(files) == 0 {
		t.Fatalf("no fixtures: %v", err)
	}
	out := map[string]map[string][]byte{}
	for _, f := range files {
		base := strings.TrimSuffix(filepath.Base(f), ".json")
		key, variant := base, ""
		if _, ok := views[base]; !ok {
			i := strings.LastIndex(base, ".")
			key, variant = base[:i], base[i+1:]
		}
		if _, ok := views[key]; !ok {
			t.Fatalf("fixture %s is for no command in views", f)
		}
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if out[key] == nil {
			out[key] = map[string][]byte{}
		}
		out[key][variant] = raw
	}
	return out
}

// testArgs are the arguments the views of some commands read.
func testArgs(key string) viewArgs {
	a := viewArgs{nodes: func() map[string]string {
		return map[string]string{
			"ed25519:zjDWVm0-zGKwbioRMbSobj04vN8DUMsq1vyj6LiQZyM": "laptop",
			"ed25519:Qm9iJ1xYtq8cH5oV3k2pEw7nL0aFdRzS4uGyT6bXvMI": "agent",
		}
	}}
	switch key {
	case "peers label":
		a.pos = []string{"agent", "env=prod"}
	case "endorse":
		a.pos = []string{"agent", "service:db"}
	case "rollout skip":
		a.pos = []string{"r1", "agent"}
	}
	return a
}

var allModes = []string{modeText, modeWide, modeJSON, modeYAML, modeName, modeManifest, "bogus"}

func golden(t *testing.T, name string, got []byte) {
	t.Helper()
	path := filepath.Join("testdata", "render", name+".golden")
	if *update {
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v (run go test ./cmd/warren -run TestRender -update)", err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("%s differs:\n--- got\n%s\n--- want\n%s", name, got, want)
	}
}

// forbidden is what a terminal would act on: C0 other than newline, DEL,
// C1, bidi controls and format characters.
var forbidden = regexp.MustCompile(`[\x00-\x09\x0b-\x1f\x7f\x{80}-\x{9f}\x{200b}-\x{200f}\x{202a}-\x{202e}\x{2066}-\x{2069}]`)

// Every command has a view and a fixture, every mode it takes shows the
// fixture as golden text, and every mode it does not take is refused. What a
// hostile fixture writes holds nothing a terminal acts on, and no line it did
// not write.
func TestRenderEveryModeOfEveryCommand(t *testing.T) {
	useFixedClock(t)
	fx := fixtures(t)
	for key := range views {
		if fx[key][""] == nil {
			t.Errorf("command %q has no fixture", key)
		}
	}
	for key, variants := range fx {
		v := views[key](testArgs(key))
		allowed := v.allowed()
		for variant, raw := range variants {
			for _, mode := range allModes {
				name := strings.ReplaceAll(key, " ", "_") + "." + variant + "." + mode
				var buf bytes.Buffer
				cmd := key
				err := v.check(cmd, mode)
				if !slices.Contains(allowed, mode) {
					if err == nil {
						t.Errorf("%s: -o %s accepted", name, mode)
					}
					continue
				}
				if err != nil {
					t.Errorf("%s: %v", name, err)
					continue
				}
				if err := v.write(&buf, outputOpts{mode: mode}, raw); err != nil {
					t.Errorf("%s: %v", name, err)
					continue
				}
				golden(t, name, buf.Bytes())
				if forbidden.Match(buf.Bytes()) {
					t.Errorf("%s: a terminal control reached the output: %q", name, buf.String())
				}
				if mode == modeJSON && !json.Valid(buf.Bytes()) {
					t.Errorf("%s: -o json is not JSON: %q", name, buf.String())
				}
				if variant == "hostile" && mode != modeJSON && mode != modeYAML && mode != modeManifest {
					// the injected "\nforged: line" must not start a line
					for _, l := range strings.Split(buf.String(), "\n") {
						if strings.HasPrefix(l, "forged:") {
							t.Errorf("%s: remote text forged a line: %q", name, l)
						}
					}
				}
			}
		}
	}
}

// -o json is the API response, whatever it holds: it parses back to the
// same value, with what a terminal acts on escaped.
func TestRenderJSONKeepsTheResponse(t *testing.T) {
	for key, variants := range fixtures(t) {
		for variant, raw := range variants {
			var buf bytes.Buffer
			if err := views[key](testArgs(key)).write(&buf, outputOpts{mode: modeJSON}, raw); err != nil {
				t.Fatal(err)
			}
			got, err := decodeJSON(buf.Bytes())
			if err != nil {
				t.Fatalf("%s.%s: %v", key, variant, err)
			}
			want, _ := decodeJSON(raw)
			a, _ := json.Marshal(got)
			b, _ := json.Marshal(want)
			if !bytes.Equal(a, b) {
				t.Errorf("%s.%s: -o json changed the response", key, variant)
			}
		}
	}
}

// --no-headers leaves the column headers out of text and wide, nothing else.
func TestRenderNoHeaders(t *testing.T) {
	useFixedClock(t)
	fx := fixtures(t)
	for _, key := range []string{"members", "peers", "get", "status"} {
		v := views[key](testArgs(key))
		for _, mode := range []string{modeText, modeWide} {
			var with, without bytes.Buffer
			if err := v.write(&with, outputOpts{mode: mode}, fx[key][""]); err != nil {
				t.Fatal(err)
			}
			if err := v.write(&without, outputOpts{mode: mode, noHeaders: true}, fx[key][""]); err != nil {
				t.Fatal(err)
			}
			golden(t, strings.ReplaceAll(key, " ", "_")+".noheaders."+mode, without.Bytes())
			if without.Len() >= with.Len() || strings.Contains(without.String(), "ACTIVE ") && key != "status" {
				t.Errorf("%s %s: headers still there:\n%s", key, mode, without.String())
			}
		}
	}
}

// Columns line up by display width: a wide (East Asian) character takes two
// columns and a combining mark none.
func TestTableAlignsWideCharacters(t *testing.T) {
	d := &doc{}
	d.table([]col{{"NAME", false}, {"STATE", false}, {"LAST", false}}, [][]string{
		{"plain", "ok", "1"},
		{"東京サーバ", "ok", "2"},
		{"café", "ok", "3"},
		{"\U0001F600 smile", "", "4"},
		{strings.Repeat("\U0001F680", 12) + " ed25519:FAKE", "ok", "5"},
		{"\u2b50\U0001FA90", "ok", "6"},
	})
	lines := strings.Split(strings.TrimRight(d.buf.String(), "\n"), "\n")
	if len(lines) != 7 {
		t.Fatalf("%q", lines)
	}
	// The second column starts at the same display column on every line.
	want := -1
	for _, l := range lines {
		i := strings.Index(l, "ok")
		if strings.HasPrefix(l, "NAME") {
			i = strings.Index(l, "STATE")
		}
		if strings.Contains(l, "<none>") {
			i = strings.Index(l, "<none>")
		}
		col := displayWidth(l[:i])
		if want < 0 {
			want = col
		}
		if col != want {
			t.Errorf("column at %d, want %d in %q", col, want, l)
		}
	}
	for _, w := range []string{"\U0001F680", "\U0001FA90", "\u2b50", "\u231a", "\U0001F004", "\U0001B000"} {
		if displayWidth(w) != 2 {
			t.Errorf("%U is %d wide, want 2", []rune(w)[0], displayWidth(w))
		}
	}
	if displayWidth("東京") != 4 || displayWidth("é") != 1 || displayWidth("\U0001F600") != 2 {
		t.Error("display widths")
	}
}

func TestAgeAndSizes(t *testing.T) {
	useFixedClock(t)
	for d, want := range map[time.Duration]string{-time.Hour: "0s", 12 * time.Second: "12s", 59 * time.Second: "59s", 5 * time.Minute: "5m",
		3 * time.Hour: "3h", 47 * time.Hour: "1d", 49 * time.Hour: "2d"} {
		if got := relAge(fixedNow.Add(-d)); got != want {
			t.Errorf("%v: %s, want %s", d, got, want)
		}
	}
	for n, want := range map[int64]string{0: "0 B", 1023: "1023 B", 1536: "1.5 KiB", 3 << 20: "3.0 MiB"} {
		if got := humanBytes(n); got != want {
			t.Errorf("%d: %s, want %s", n, got, want)
		}
	}
	if cell("  ") != "<none>" || cell("a\nb") != "a b" {
		t.Error("cell")
	}
}

// get understands the plural, singular and short names of a kind, and a
// listing of one kind shows that kind's columns.
func TestGetUsesTheKindRegistry(t *testing.T) {
	useFixedClock(t)
	fx := fixtures(t)
	var buf bytes.Buffer
	v := views["get"](testArgs("get"))
	if err := v.write(&buf, outputOpts{mode: modeText}, fx["get"]["programs"]); err != nil {
		t.Fatal(err)
	}
	head := strings.SplitN(buf.String(), "\n", 2)[0]
	if !strings.Contains(head, "PATH") || strings.Contains(head, "KIND") {
		t.Errorf("a single kind lacks its columns or shows KIND: %q", head)
	}
	buf.Reset()
	if err := v.write(&buf, outputOpts{mode: modeText}, fx["get"][""]); err != nil {
		t.Fatal(err)
	}
	if head := strings.SplitN(buf.String(), "\n", 2)[0]; !strings.HasPrefix(head, "KIND") || strings.Contains(head, "PATH") {
		t.Errorf("several kinds: %q", head)
	}
}

// Every command of main.go that shows a response through the layer is a key
// of views, so no command is left out of the mode tests above.
func TestMainShowsOnlyListedViews(t *testing.T) {
	src, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	re := regexp.MustCompile(`ctl\.(?:show|render|change)\("([^"]+)"`)
	found := map[string]bool{}
	for _, m := range re.FindAllStringSubmatch(string(src), -1) {
		found[m[1]] = true
		if _, ok := views[m[1]]; !ok {
			t.Errorf("main.go shows %q, which is not in views", m[1])
		}
	}
	// stop and start pass the command word.
	found["stop"], found["start"] = true, true
	for key := range views {
		if !found[key] && key != "version" {
			t.Errorf("views has %q, which main.go does not show", key)
		}
	}
}

// get's NODE falls back to a short key when the members call gives no name,
// and shows ENABLED's default for a Program that does not say.
func TestGetNodeFallbackAndDefaults(t *testing.T) {
	useFixedClock(t)
	fx := fixtures(t)
	v := getView(viewArgs{pos: []string{"programs"}, nodes: func() map[string]string { return nil }})
	var buf bytes.Buffer
	if err := v.write(&buf, outputOpts{mode: modeText}, fx["get"]["programs"]); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "zjDWVm0-") || strings.Contains(buf.String(), "laptop") {
		t.Errorf("no short key fallback:\n%s", buf.String())
	}
	if strings.Count(buf.String(), "yes") != 3 {
		t.Errorf("ENABLED has no default:\n%s", buf.String())
	}
	// An empty answer to a kind asked for still has that kind's columns.
	buf.Reset()
	if err := v.write(&buf, outputOpts{mode: modeText}, []byte(`{"objects":[]}`)); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "PATH") || strings.Contains(buf.String(), "KIND") {
		t.Errorf("empty get lacks the kind's columns: %q", buf.String())
	}
}

// get and delete read the kind the same way, and refuse a word nobody knows.
func TestResourceArgs(t *testing.T) {
	for _, tc := range []struct {
		pos        []string
		kind, name string
		bad        bool
	}{
		{nil, "", "", false},
		{[]string{"programs"}, "Program", "", false},
		{[]string{"prog", "x"}, "Program", "x", false},
		{[]string{"Program", "x"}, "Program", "x", false},
		{[]string{"program/x"}, "Program", "x", false},
		{[]string{"nodes"}, "Node", "", false},
		{[]string{"progam"}, "", "", true},
		{[]string{"program/x", "y"}, "", "", true},
		{[]string{"program/"}, "", "", true},
		{[]string{"program", "x", "y"}, "", "", true},
	} {
		res, name, err := resourceArgs(tc.pos, verbGet)
		kind := res.Name
		if (err != nil) != tc.bad || kind != tc.kind || name != tc.name {
			t.Errorf("%v: %q %q %v", tc.pos, kind, name, err)
		}
	}
}

// YAML never changes a value: whatever -o yaml shows reads back as what the
// answer holds, which is what -o json shows. A value that cannot be shown
// faithfully makes the command fail rather than print another one.
func TestRenderYAMLKeepsTheResponse(t *testing.T) {
	useFixedClock(t)
	for key, variants := range fixtures(t) {
		for variant, raw := range variants {
			v := views[key](testArgs(key))
			var buf bytes.Buffer
			if err := v.write(&buf, outputOpts{mode: modeYAML}, raw); err != nil {
				t.Errorf("%s.%s: %v", key, variant, err)
				continue
			}
			want, _ := decodeJSON(raw)
			var doc yaml.Node
			if err := yaml.Unmarshal(buf.Bytes(), &doc); err != nil {
				t.Errorf("%s.%s: %v", key, variant, err)
				continue
			}
			got, ok := nodeValue(&doc)
			if !ok {
				t.Errorf("%s.%s: not a JSON value:\n%s", key, variant, buf.String())
				continue
			}
			if !sameJSON(got, want) {
				t.Errorf("%s.%s: -o yaml differs from -o json:\n%s", key, variant, buf.String())
			}
		}
	}
}

func TestToYAMLIsValuePreserving(t *testing.T) {
	for _, s := range []string{"\u200btrue", "\u00adtrue", "\u202etrue", "\u200b123", "\u200b#x", "\u200bnull", "\u200b~",
		"\u200b- a", "\u200b*al", " true", "true", "null", "123", "a: b", "x\u200b: y", "\U0001F680\u200b", "line\nbreak", "\ttab", "\x1b[2J", "\u200b\\", "a\\\u200bb", "wyesc0z", "\\u200b"} {
		raw, _ := json.Marshal(map[string]any{"v": s, s: []any{s, 1, true, nil}})
		y, err := toYAML(raw)
		if err != nil {
			t.Errorf("%q: %v", s, err)
			continue
		}
		var doc yaml.Node
		if err := yaml.Unmarshal(y, &doc); err != nil {
			t.Errorf("%q: %v\n%s", s, err, y)
			continue
		}
		back, _ := nodeValue(&doc)
		want, _ := decodeJSON(raw)
		if !sameJSON(back, want) {
			t.Errorf("%q: read back as %v\n%s", s, back, y)
		}
		if forbidden.Match(y) {
			t.Errorf("%q: a terminal control in %q", s, y)
		}
	}
}

// The text shows a table's own limits: emoji presentation, blank looking
// characters and the symbol block.
func TestWidthAndBlanks(t *testing.T) {
	for s, want := range map[string]int{"\u2614": 2, "\u2702": 2, "\u2194\ufe0f": 2, "\u00a9\ufe0f": 2, "#\ufe0f\u20e3": 2, "e\u0301": 1, "a\ufe0f": 2} {
		if got := displayWidth(s); got != want {
			t.Errorf("%q: width %d, want %d", s, got, want)
		}
	}
	if got := cell("prod\u2800\u2800\u2800yes\u3164no"); got != "prod yes no" {
		t.Errorf("blank looking characters: %q", got)
	}
}

// A view that ends on key and value lines still shows them.
func TestWriteFlushes(t *testing.T) {
	v := outView{text: func(d *doc, _ []byte) error { d.kv("A", "1"); return nil }}
	var buf bytes.Buffer
	if err := v.write(&buf, outputOpts{mode: modeText}, []byte(`{}`)); err != nil || buf.String() != "A:  1\n" {
		t.Errorf("%q %v", buf.String(), err)
	}
}

func TestDeleteRefs(t *testing.T) {
	refs, err := deleteRefs([]string{"program/a", "service/b"})
	if err != nil || len(refs) != 2 || refs[1]["kind"] != "Service" || refs[1]["name"] != "b" {
		t.Errorf("%v %v", refs, err)
	}
	if refs, err = deleteRefs([]string{"Program", "x"}); err != nil || len(refs) != 1 {
		t.Errorf("%v %v", refs, err)
	}
	for _, bad := range [][]string{{"program/a", "b"}, {"program/a", "service"}, {"program"}, {"member/x"}, {"program/"}} {
		if refs, err := deleteRefs(bad); err == nil {
			t.Errorf("%v accepted: %v", bad, refs)
		}
	}
	if _, _, err := resourceArgs([]string{"program/"}, verbGet); err == nil || !strings.Contains(err.Error(), "needs a name") {
		t.Errorf("program/: %v", err)
	}
}

// A number is never changed on its way out: not rounded above 2^53, not put
// in exponent form, not made a float.
func TestNumbersAreNeverChanged(t *testing.T) {
	raw := []byte(`{"a":9007199254740993,"b":12345678901234567890,"c":1258291,"d":268435456,"e":1000000,"f":1.5,"g":1e3,"h":-0,"i":0.1,"j":[18446744073709551615]}`)
	var buf bytes.Buffer
	if err := (outView{}).write(&buf, outputOpts{mode: modeJSON}, raw); err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{"9007199254740993", "12345678901234567890", "1258291", "268435456", "1000000", "1.5", "1e3", "18446744073709551615"} {
		if !strings.Contains(buf.String(), n) {
			t.Errorf("-o json lost %s:\n%s", n, buf.String())
		}
	}
	y, err := toYAML(raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{"9007199254740993", "12345678901234567890", "1258291", "268435456", "1000000", "1.5", "1e3", "18446744073709551615"} {
		if !strings.Contains(string(y), ": "+n+"\n") && !strings.Contains(string(y), "- "+n+"\n") {
			t.Errorf("-o yaml lost %s:\n%s", n, y)
		}
	}
	if strings.Contains(string(y), "e+") {
		t.Errorf("-o yaml has an exponent form:\n%s", y)
	}
	// An integer past 64 bits is a plain scalar, as received, with no tag.
	y, err = toYAML([]byte(`{"n":123456789012345678901234567890,"f":1e400}`))
	if err != nil || !strings.Contains(string(y), ": 123456789012345678901234567890\n") || !strings.Contains(string(y), "f: 1e400\n") || strings.Contains(string(y), "!!") {
		t.Errorf("a huge integer: %v\n%s", err, y)
	}
}

// A document that would not read back as it was given is refused.
func TestYAMLRefusesAnUnfaithfulDocument(t *testing.T) {
	old := yamlEmit
	defer func() { yamlEmit = old }()
	yamlEmit = func(v any) ([]byte, error) {
		b, err := old(v)
		return bytes.Replace(b, []byte("true"), []byte("false"), 1), err
	}
	if _, err := toYAML([]byte(`{"ok":true}`)); !errors.Is(err, errYAMLUnfaithful) {
		t.Errorf("a changed document was not refused: %v", err)
	}
}

// The stand-in for an escaped string cannot be forged by a string of the
// answer, written with escapes or not.
func TestYAMLTokenIsCollisionProof(t *testing.T) {
	// "a" is the stand-in's name written with an escaped first letter, so
	// the raw bytes do not hold the prefix but the decoded string does.
	raw := []byte(`{"a":"` + "\\" + `u0077yesc0z","b":"` + "\\" + `u200bx","c":"wyescx0z"}`)
	y, err := toYAML(raw)
	if err != nil {
		t.Fatal(err)
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(y, &doc); err != nil {
		t.Fatal(err)
	}
	got, _ := nodeValue(&doc)
	want, _ := decodeJSON(raw)
	if !sameJSON(got, want) {
		t.Errorf("read back differently:\n%s", y)
	}
}

// A space of any kind is a space in a cell, and a value written like the
// placeholder is not one.
func TestCellSpacesAndPlaceholders(t *testing.T) {
	if got := cell("a\u00a0b\u3000c"); got != "a b c" {
		t.Errorf("non-ASCII spaces: %q", got)
	}
	if got := cell(""); got != "<none>" {
		t.Errorf("empty: %q", got)
	}
	if got := cell("<none>"); got == "<none>" {
		t.Errorf("a value of <none> reads as the placeholder")
	}
	if got := cell("<binary, 5 bytes>"); got == "<binary, 5 bytes>" {
		t.Errorf("a value written like a placeholder reads as one")
	}
	if got := cell(placeholder("<binary, 5 bytes>")); got != "<binary, 5 bytes>" {
		t.Errorf("the view's own placeholder: %q", got)
	}
}

// --no-headers is refused where it would be ignored.
func TestNoHeadersRefusal(t *testing.T) {
	if err := views["status"](testArgs("status")).checkHeaders("status", modeJSON, true); err == nil {
		t.Error("--no-headers with -o json was not refused")
	}
	if err := views["status"](testArgs("status")).checkHeaders("status", modeText, true); err != nil {
		t.Error(err)
	}
	if err := views["init"](testArgs("init")).checkHeaders("init", modeText, true); err == nil {
		t.Error("--no-headers on a command with no tables was not refused")
	}
}

// A backslash is escaped in a quoted scalar, so a string that needs quoting
// and holds one reads back as it was.
func TestYAMLQuotedEscapesBackslash(t *testing.T) {
	if got := yamlQuoted("a\\\u200bb"); got != `"a\\\u200Bb"` {
		t.Errorf("yamlQuoted: %q", got)
	}
}

// get -o manifest | apply -f gives back the numbers it was given, byte for
// byte, and the reader refuses what JSON cannot say.
func TestManifestRoundTripKeepsNumbers(t *testing.T) {
	nums := []string{"9007199254740993", "9007199254740993.0", "12345678901234567890", "123456789012345678901234567890", "1e400", "1.0", "-0", "1E3", "1.0e+2", "0.1", "268435456"}
	spec := `{"path":"/bin/x","config":{`
	for i, n := range nums {
		if i > 0 {
			spec += ","
		}
		spec += fmt.Sprintf(`"n%d":%s`, i, n)
	}
	// Strings that look like numbers stay strings, quoted on output.
	spec += `,"s1":"1e400","s2":"123456789012345678901234567890","s3":"007","s4":"<<","<<":"merge"}}`
	obj := `{"apiVersion":"warren/v1","kind":"Program","metadata":{"name":"x"},"spec":` + spec + `}`
	raw := []byte(`{"objects":[{"object":` + obj + `}]}`)
	var buf bytes.Buffer
	if err := views["get"](testArgs("get")).write(&buf, outputOpts{mode: modeManifest}, raw); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "m.yaml")
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	ms, err := readManifests(path, "")
	if err != nil {
		t.Fatalf("%v\n%s", err, buf.String())
	}
	if len(ms) != 1 {
		t.Fatalf("%d objects", len(ms))
	}
	for i, n := range nums {
		if !strings.Contains(string(ms[0].Spec), fmt.Sprintf(`"n%d":%s`, i, n)) {
			t.Errorf("%s did not come back as written: %s", n, ms[0].Spec)
		}
	}
	for _, want := range []string{`"s1":"1e400"`, `"s2":"123456789012345678901234567890"`, `"s3":"007"`, `"s4":"\u003c\u003c"`, `"\u003c\u003c":"merge"`} {
		if !strings.Contains(string(ms[0].Spec), want) {
			t.Errorf("%s did not stay a string: %s", want, ms[0].Spec)
		}
	}
	// A plain << written by hand is a value too, not a refusal.
	if ms, err := readDoc(t, manifestHead+"spec: {path: /bin/x, v: <<}\n"); err != nil || !strings.Contains(string(ms[0].Spec), `"v":"\u003c\u003c"`) {
		t.Errorf("a plain << value: %v", err)
	}
	// Our own output never tags a number, so the tagged forms the reader
	// refuses cannot be in it.
	if strings.Contains(buf.String(), "!!") {
		t.Errorf("a tag in the manifest:\n%s", buf.String())
	}
}

func TestReadManifestsRefusesNumbersJSONCannotSay(t *testing.T) {
	for _, n := range []string{".inf", "-.inf", ".nan", "0x1F", "0o17", "+1", "1_000", ".5", "1."} {
		path := filepath.Join(t.TempDir(), "m.yaml")
		doc := "kind: Program\nmetadata: {name: x}\nspec: {path: /bin/x, n: " + n + "}\n"
		if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := readManifests(path, ""); err == nil {
			t.Errorf("%s was accepted", n)
		}
	}
	// Aliases and merge keys still work.
	path := filepath.Join(t.TempDir(), "m.yaml")
	doc := "kind: Program\nmetadata: {name: x}\nspec:\n  base: &b {a: 1, b: 2}\n  path: /bin/x\n  copy: *b\n  mixed:\n    <<: *b\n    b: 3\n"
	if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
		t.Fatal(err)
	}
	ms, err := readManifests(path, "")
	if err != nil || !strings.Contains(string(ms[0].Spec), `"mixed":{"a":1,"b":3}`) || !strings.Contains(string(ms[0].Spec), `"copy":{"a":1,"b":2}`) {
		t.Errorf("aliases: %v %s", err, ms[0].Spec)
	}
}

func TestDecodeJSONRefusesTrailingData(t *testing.T) {
	for _, raw := range []string{`{"a":1}trailing`, `{"a":1} {"b":2}`} {
		if _, err := decodeJSON([]byte(raw)); err == nil {
			t.Errorf("%q was accepted", raw)
		}
	}
}

func TestEscapedPlaceholdersDiffer(t *testing.T) {
	seen := map[string]string{}
	for _, v := range []string{"<none>", `\<none>`, `\\<none>`, "<x>", `\<x>`} {
		c := cell(v)
		if prev, ok := seen[c]; ok {
			t.Errorf("%q and %q both show as %q", prev, v, c)
		}
		seen[c] = v
	}
	if cell(`\path`) != `\path` {
		t.Errorf("a backslash alone is escaped: %q", cell(`\path`))
	}
}

func TestSameSpecComparesNumbersAsWritten(t *testing.T) {
	a := map[string]json.RawMessage{"n": json.RawMessage(`9007199254740993`)}
	b := map[string]json.RawMessage{"n": json.RawMessage(`9007199254740992`)}
	if sameSpec(a, b) || !sameSpec(a, a) {
		t.Error("sameSpec rounds numbers")
	}
}

func readDoc(t *testing.T, doc string) ([]daemon.Manifest, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "m.yaml")
	if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
		t.Fatal(err)
	}
	return readManifests(path, "")
}

const manifestHead = "kind: Program\nmetadata: {name: x}\n"

// What the YAML library checks when it decodes into a value is still
// checked: duplicate keys, alias bombs and anchors that hold themselves.
func TestReadManifestsKeepsTheYAMLChecks(t *testing.T) {
	for name, doc := range map[string]string{
		"duplicate key in the spec": manifestHead + "spec: {path: /bin/x, dup: 1, dup: 2}\n",
		"duplicate kind":            manifestHead + "kind: Service\nspec: {path: /bin/x}\n",
		"self-referencing mapping":  manifestHead + "spec: {path: /bin/x, m: &m {<<: *m}}\n",
		"self-referencing sequence": manifestHead + "spec: {path: /bin/x, m: &m [*m]}\n",
	} {
		if _, err := readDoc(t, doc); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	// A billion laughs document (a few hundred bytes) is refused fast.
	var b strings.Builder
	b.WriteString(manifestHead + "spec:\n  path: /bin/x\n  l0: &l0 [x, x, x, x, x, x, x, x, x, x]\n")
	for i := 1; i <= 4; i++ {
		fmt.Fprintf(&b, "  l%d: &l%d [%s]\n", i, i, strings.TrimSuffix(strings.Repeat(fmt.Sprintf("*l%d, ", i-1), 10), ", "))
	}
	_, err := readDoc(t, b.String())
	if err == nil || !strings.Contains(err.Error(), "aliasing") {
		t.Errorf("alias bomb (%d bytes): %v", b.Len(), err)
	}
	// One large scalar aliased many times stays under the library's node
	// count check, so the reader's own byte budget refuses it.
	b.Reset()
	b.WriteString(manifestHead + "spec:\n  path: /bin/x\n  big: &big " + strings.Repeat("a", 100<<10) + "\n  copies: [")
	for i := 0; i < 900; i++ {
		b.WriteString("*big, ")
	}
	b.WriteString("*big]\n")
	_, err = readDoc(t, b.String())
	if err == nil || !strings.Contains(err.Error(), "too large") {
		t.Errorf("scalar alias bomb (%d bytes): %v", b.Len(), err)
	}
}

// A key tagged !!merge that is not << is a key like any other: it is not a
// merge, and a key that is not a string is refused, not followed.
func TestMergeTaggedKeyIsNotAMerge(t *testing.T) {
	_, err := readDoc(t, manifestHead+"spec: {path: /bin/x, b: &b {y: 1}, m: {!!merge x: *b}}\n")
	if err == nil {
		t.Error("a !!merge tagged key that is not << was accepted")
	}
	ms, err := readDoc(t, manifestHead+"spec: {path: /bin/x, b: &b {y: 1}, m: {<<: *b, z: 2}}\n")
	if err != nil || !strings.Contains(string(ms[0].Spec), `"y":1`) {
		t.Errorf("a real merge: %v %s", err, ms[0].Spec)
	}
}

func TestReadManifestsTimestampsTagsAndMessages(t *testing.T) {
	ms, err := readDoc(t, manifestHead+"spec: {path: /bin/x, since: 2001-12-14, at: 2001-12-14T21:59:43.10-05:00}\n")
	if err != nil || !strings.Contains(string(ms[0].Spec), `"since":"2001-12-14"`) || !strings.Contains(string(ms[0].Spec), `"at":"2001-12-14T21:59:43.10-05:00"`) {
		t.Errorf("timestamps: %v %s", err, ms[0].Spec)
	}
	// A custom tag or !!binary is refused, not dropped or decoded.
	for _, v := range []string{"!foo bar", "!!binary /w==", "!foo {a: 1}", "!foo [1]"} {
		if _, err := readDoc(t, manifestHead+"spec: {path: /bin/x, v: "+v+"}\n"); err == nil {
			t.Errorf("%s was accepted", v)
		}
	}
	// A number JSON cannot say is said so.
	if _, err := readDoc(t, manifestHead+"spec: {path: /bin/x, n: 0x1F}\n"); err == nil || !strings.Contains(err.Error(), "not a number JSON can say") {
		t.Errorf("message: %v", err)
	}
	// Depth is limited.
	if _, err := readDoc(t, manifestHead+"spec: {path: /bin/x, d: "+strings.Repeat("[", 100)+strings.Repeat("]", 100)+"}\n"); err == nil || !strings.Contains(err.Error(), "deeply") {
		t.Errorf("depth: %v", err)
	}
	// With several merged mappings the first wins.
	ms, err = readDoc(t, manifestHead+"spec:\n  path: /bin/x\n  a: &a {k: 1}\n  b: &b {k: 2, j: 3}\n  m:\n    <<: [*a, *b]\n")
	if err != nil || !strings.Contains(string(ms[0].Spec), `"m":{"j":3,"k":1}`) {
		t.Errorf("merge order: %v %s", err, ms[0].Spec)
	}
}
