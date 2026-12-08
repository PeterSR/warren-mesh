// Command layerlint keeps the module's packages in layers.
//
// Every package of the module is placed in a layer by layers.txt, and may
// import only packages of its own layer or a lower one:
//
//	lib < framework < vocabulary < engine < composition < cmd
//
// lib imports nothing of the module outside lib and has no baseline, ever.
// framework imports lib only. A package of the test-only layer (test
// harnesses, fakes, end to end tests) may import anything but may be
// imported only from test files and other test-only packages. Test files
// may import across layers, except that lib and framework packages' tests
// stay within lib and framework. The public SDK
// (sdk/go/...) may use internal lib and framework packages, and nothing else
// from internal/ unless the baseline says so. A first-party plugin (cmd/
// other than cmd/warren) imports nothing from internal/, except that its
// tests may use the packages of pluginTestMayUse. Those packages import only
// the standard library, lib packages and each other.
//
// A package that layers.txt does not place fails: a new package has to be
// put in a layer. baseline.txt freezes violations that already existed. It
// may only shrink: a new violation fails, and so does a baseline entry that
// no longer occurs, so fixing a violation means deleting its line.
//
// Run it from the repository root: go run ./scripts/layerlint
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/modules"
)

// The layers, lowest first.
const (
	Lib         = "lib"
	Framework   = "framework"
	Vocabulary  = "vocabulary"
	Engine      = "engine"
	Composition = "composition"
	Cmd         = "cmd"
	TestOnly    = "test-only"
)

var rank = map[string]int{Lib: 0, Framework: 1, Vocabulary: 2, Engine: 3, Composition: 4, Cmd: 5}

// Shape holds the path shapes the rules key on. The repository's is
// repoShape; the unit tests use a synthetic one.
type Shape struct {
	Internal string            // prefix of the core's internal packages, with a trailing slash
	IsSDK    func(string) bool // the public SDK
	IsPlugin func(string) bool // a first-party plugin
	// PluginTestMayUse is the set of internal packages a plugin's tests may
	// import. Its members import (outside their test files) only lib
	// packages and each other, so they cannot quietly start importing
	// Warren's nouns.
	PluginTestMayUse []string
}

var repoShape = Shape{
	Internal: "internal/",
	IsSDK:    func(p string) bool { return p == "sdk/go" || strings.HasPrefix(p, "sdk/go/") },
	IsPlugin: func(p string) bool {
		return strings.HasPrefix(p, "cmd/") && p != "cmd/warren" && !strings.HasPrefix(p, "cmd/warren/")
	},
	PluginTestMayUse: []string{"sdk/go/testkit/testproc", "sdk/go/testkit/testwait", "sdk/go/testkit/warrentest"},
}

// Package is the part of go list's answer the checker reads. Paths are
// relative to the module.
type Package struct {
	Path    string
	Imports []string // non-test imports
	Tests   []string // imports of test files, in-package and external
}

// Layers maps module-relative package paths to layers. A key ending in
// "/..." places a whole subtree; the longest matching key wins.
type Layers map[string]string

func (l Layers) Of(pkg string) (string, bool) {
	best, layer := -1, ""
	for k, v := range l {
		prefix, tree := strings.CutSuffix(k, "/...")
		if k == pkg || tree && (pkg == prefix || strings.HasPrefix(pkg, prefix+"/")) {
			if len(k) > best {
				best, layer = len(k), v
			}
		}
	}
	return layer, best >= 0
}

func main() {
	dir := "."
	if len(os.Args) > 1 {
		dir = os.Args[1]
	}
	problems, err := run(dir)
	if err != nil {
		fmt.Fprintln(os.Stderr, "layerlint:", err)
		os.Exit(2)
	}
	for _, p := range problems {
		fmt.Fprintln(os.Stderr, p)
	}
	if len(problems) > 0 {
		fmt.Fprintf(os.Stderr, "layerlint: %d problem(s); see scripts/layerlint/main.go and docs/architecture.md (Layers)\n", len(problems))
		os.Exit(1)
	}
}

func run(dir string) ([]string, error) {
	layers, err := readLayers(filepath.Join(dir, "scripts/layerlint/layers.txt"))
	if err != nil {
		return nil, err
	}
	baseline, err := readBaseline(filepath.Join(dir, "scripts/layerlint/baseline.txt"))
	if err != nil {
		return nil, err
	}
	var all []Package
	seen := map[string]bool{}
	// Every platform builds different files, so every one is checked.
	for _, goos := range []string{"linux", "darwin", "windows"} {
		var pkgs []Package
		for _, m := range modules.Repo.Modules {
			ps, err := list(filepath.Join(dir, filepath.FromSlash(m.Dir)), goos)
			if err != nil {
				return nil, err
			}
			pkgs = append(pkgs, ps...)
		}
		for _, p := range pkgs {
			if !seen[p.Path] {
				seen[p.Path] = true
				all = append(all, p)
				continue
			}
			for i := range all {
				if all[i].Path == p.Path {
					all[i].Imports = union(all[i].Imports, p.Imports)
					all[i].Tests = union(all[i].Tests, p.Tests)
				}
			}
		}
	}
	return Check(repoShape, layers, baseline, all), nil
}

func union(a, b []string) []string {
	return slices.Compact(slices.Sorted(slices.Values(slices.Concat(a, b))))
}

// list asks go list for the packages of the module in dir, built for goos.
// Paths are relative to modules.Root, so a package of any module of the
// repository has one name.
func list(dir, goos string) ([]Package, error) {
	module := modules.Root
	out, err := goCmd(dir, goos, "list", "-e", "-json=ImportPath,Imports,TestImports,XTestImports", "./...")
	if err != nil {
		return nil, err
	}
	rel := func(imps []string) []string {
		var r []string
		for _, imp := range imps {
			if p, ok := strings.CutPrefix(imp, module+"/"); ok {
				r = append(r, p)
			}
		}
		return r
	}
	var pkgs []Package
	dec := json.NewDecoder(bytes.NewReader(out))
	for {
		var p struct {
			ImportPath                         string
			Imports, TestImports, XTestImports []string
		}
		if err := dec.Decode(&p); err == io.EOF {
			break
		} else if err != nil {
			return nil, err
		}
		name := strings.TrimPrefix(p.ImportPath, module)
		name = strings.TrimPrefix(name, "/")
		if name == "" {
			name = "."
		}
		pkgs = append(pkgs, Package{Path: name, Imports: rel(p.Imports), Tests: rel(slices.Concat(p.TestImports, p.XTestImports))})
	}
	return pkgs, nil
}

func goCmd(dir, goos string, args ...string) ([]byte, error) {
	cmd := exec.Command("go", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOOS="+goos, "CGO_ENABLED=0")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("go %s: %v\n%s", strings.Join(args, " "), err, stderr.String())
	}
	return out, nil
}

// Violation names one forbidden import: "from -> to".
func violation(from, to string) string { return from + " -> " + to }

// Check returns the problems: unplaced packages, imports the layer rules
// forbid that the baseline does not list, and baseline entries that no
// longer occur.
func Check(shape Shape, layers Layers, baseline map[string]bool, pkgs []Package) []string {
	var problems []string
	found := map[string]string{}
	for _, p := range pkgs {
		layer, ok := layers.Of(p.Path)
		if !ok {
			problems = append(problems, fmt.Sprintf("%s: not in a layer; add it to scripts/layerlint/layers.txt", p.Path))
			continue
		}
		if _, known := rank[layer]; !known && layer != TestOnly {
			problems = append(problems, fmt.Sprintf("%s: unknown layer %q in layers.txt", p.Path, layer))
			continue
		}
		for _, imp := range slices.Concat(p.Imports, p.Tests) {
			isTest := !slices.Contains(p.Imports, imp)
			if why := forbidden(shape, layers, p.Path, layer, imp, isTest); why != "" {
				found[violation(p.Path, imp)] = why
			}
		}
	}
	for _, k := range sorted(found) {
		if !baseline[k] {
			problems = append(problems, fmt.Sprintf("%s: %s", k, found[k]))
		}
	}
	for _, k := range sorted(baseline) {
		if _, ok := found[k]; !ok {
			problems = append(problems, fmt.Sprintf("%s: in baseline.txt but no longer occurs; delete the line", k))
		}
	}
	return problems
}

func sorted[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// forbidden says why from, in layer, may not import to, or "".
func forbidden(shape Shape, layers Layers, from, layer, to string, test bool) string {
	toLayer, ok := layers.Of(to)
	if !ok {
		return "" // reported as unplaced
	}
	if shape.IsPlugin(from) && strings.HasPrefix(to, shape.Internal) {
		if test && slices.Contains(shape.PluginTestMayUse, to) {
			return ""
		}
		return fmt.Sprintf("a plugin imports nothing from %s; use the SDK", shape.Internal)
	}
	if !test && slices.Contains(shape.PluginTestMayUse, from) && toLayer != Lib && !slices.Contains(shape.PluginTestMayUse, to) {
		return fmt.Sprintf("%s may be imported by plugins' tests, so it imports only lib packages and the other members of that set, not %s", from, to)
	}
	if layer == TestOnly {
		return ""
	}
	if toLayer == TestOnly {
		if test {
			return ""
		}
		return fmt.Sprintf("%s is test-only and may be imported only from test files", to)
	}
	if test && layer != Lib && layer != Framework {
		return "" // a test may reach across layers (conformance tests, end to end checks)
	}
	if shape.IsSDK(from) && strings.HasPrefix(to, shape.Internal) && rank[toLayer] > rank[Framework] {
		return fmt.Sprintf("the SDK imports %s %s package %s; only lib and framework may be used", shape.Internal, toLayer, to)
	}
	switch {
	case layer == Lib && toLayer != Lib:
		return fmt.Sprintf("lib imports %s package %s; lib imports lib only", toLayer, to)
	case layer == Framework && rank[toLayer] > rank[Framework]:
		return fmt.Sprintf("framework imports %s package %s; framework imports lib and framework only", toLayer, to)
	case rank[toLayer] > rank[layer]:
		return fmt.Sprintf("%s imports higher %s package %s", layer, toLayer, to)
	}
	return ""
}

func readLayers(file string) (Layers, error) {
	lines, err := readLines(file)
	if err != nil {
		return nil, err
	}
	layers := Layers{}
	for _, l := range lines {
		f := strings.Fields(l)
		if len(f) != 2 {
			return nil, fmt.Errorf("%s: want \"<package> <layer>\", got %q", file, l)
		}
		if _, dup := layers[f[0]]; dup {
			return nil, fmt.Errorf("%s: %s placed twice", file, f[0])
		}
		layers[f[0]] = f[1]
	}
	return layers, nil
}

func readBaseline(file string) (map[string]bool, error) {
	lines, err := readLines(file)
	if err != nil {
		return nil, err
	}
	b := map[string]bool{}
	for _, l := range lines {
		from, to, ok := strings.Cut(l, " -> ")
		if !ok || path.Clean(from) != from {
			return nil, fmt.Errorf("%s: want \"<from> -> <to>\", got %q", file, l)
		}
		b[violation(from, strings.TrimSpace(to))] = true
	}
	return b, nil
}

// readLines returns the lines of file without comments (# to end of line)
// and blank lines.
func readLines(file string) ([]string, error) {
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var lines []string
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		l, _, _ := strings.Cut(sc.Text(), "#")
		if l = strings.TrimSpace(l); l != "" {
			lines = append(lines, l)
		}
	}
	return lines, sc.Err()
}
