package main

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/modules"
)

// synth is a registry with invented directories that no package move touches.
func synth() modules.Registry {
	return modules.Registry{
		Modules: []modules.Module{
			{Dir: ".", Kind: modules.KindCore},
			{Dir: "api", Kind: modules.KindAPI},
			{Dir: "bin/p-x", Kind: modules.KindPlugin},
			{Dir: "bin/p-y", Kind: modules.KindPlugin},
		},
		Binaries: []modules.Binary{
			{Name: "core-bin", Module: ".", Main: "./app/core-bin", Platforms: modules.Platforms, Released: true, Ldflags: "-X extra.v=1"},
			{Name: "p-x", Module: "bin/p-x", Main: ".", Platforms: []string{"linux/amd64", "linux/arm64"}, Released: true},
			{Name: "p-y", Module: "bin/p-y", Main: ".", Platforms: modules.Platforms},
		},
	}
}

func newTool(r modules.Registry, root string) (*tool, *bytes.Buffer, *bytes.Buffer) {
	var out, errb bytes.Buffer
	return &tool{reg: r, root: root, stdout: &out, stderr: &errb}, &out, &errb
}

func TestListAndBinaries(t *testing.T) {
	tl, out, _ := newTool(synth(), "")
	if err := tl.run([]string{"list"}); err != nil {
		t.Fatal(err)
	}
	if got := out.String(); got != ".\napi\nbin/p-x\nbin/p-y\n" {
		t.Errorf("list: %q", got)
	}
	out.Reset()
	if err := tl.run([]string{"list", "-kind", "plugin"}); err != nil {
		t.Fatal(err)
	}
	if got := out.String(); got != "bin/p-x\nbin/p-y\n" {
		t.Errorf("list -kind plugin: %q", got)
	}
	out.Reset()
	if err := tl.run([]string{"binaries", "-released"}); err != nil {
		t.Fatal(err)
	}
	want := "core-bin\t.\t./app/core-bin\tlinux/amd64,linux/arm64,darwin/amd64,darwin/arm64,windows/amd64,windows/arm64\n" +
		"p-x\tbin/p-x\t.\tlinux/amd64,linux/arm64\n"
	if got := out.String(); got != want {
		t.Errorf("binaries -released: %q", got)
	}
	out.Reset()
	if err := tl.run([]string{"binaries"}); err != nil || strings.Count(out.String(), "\n") != 3 {
		t.Errorf("binaries: %v %q", err, out.String())
	}
}

func TestRoute(t *testing.T) {
	order, got, err := route(synth(), []string{
		"./api/sub/...", Root("/bin/p-y"), "./core/z", `./api\x`, "./bin/p-x/...",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(order, []string{".", "api", "bin/p-x", "bin/p-y"}) {
		t.Errorf("order %v", order)
	}
	for dir, want := range map[string][]string{
		".":       {"./core/z"},
		"api":     {"./sub/...", "./x"},
		"bin/p-x": {"./..."},
		"bin/p-y": {"."},
	} {
		if !slices.Equal(got[dir], want) {
			t.Errorf("module %s: %v, want %v", dir, got[dir], want)
		}
	}
	if _, _, err := route(synth(), []string{"example.com/other"}); err == nil {
		t.Error("a foreign import path was routed")
	}
}

// Root builds a full import path from the module path.
func Root(rest string) string { return modules.Root + rest }

func TestPlan(t *testing.T) {
	tl, _, _ := newTool(synth(), "")
	specs, err := tl.plan("go", []string{"vet", "./..."})
	if err != nil || len(specs) != 4 {
		t.Fatalf("plan without --: %v %d", err, len(specs))
	}
	for _, s := range specs {
		if !slices.Contains(s.Env, "GOWORK=off") || !slices.Equal(s.Args, []string{"vet", "./..."}) {
			t.Errorf("spec %+v", s)
		}
	}
	specs, err = tl.plan("go", []string{"test", "-race", "--", "./bin/p-y/...", "./api"})
	if err != nil || len(specs) != 2 {
		t.Fatalf("plan with --: %v %+v", err, specs)
	}
	if specs[0].Module != "api" || !slices.Equal(specs[0].Args, []string{"test", "-race", "."}) ||
		specs[1].Module != "bin/p-y" || !slices.Equal(specs[1].Args, []string{"test", "-race", "./..."}) {
		t.Errorf("routed specs %+v", specs)
	}
	if _, err := tl.plan("go", []string{"test", "--"}); err == nil {
		t.Error("-- without patterns accepted")
	}
}

func TestTargetOnChildrenOnly(t *testing.T) {
	tl, _, _ := newTool(synth(), "")
	if err := tl.run([]string{"-goos", "darwin", "-goarch", "arm64", "list"}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(tl.childEnv(), []string{"GOWORK=off", "GOOS=darwin", "GOARCH=arm64"}) {
		t.Errorf("child env %v", tl.childEnv())
	}
}

func TestBuildSpecs(t *testing.T) {
	tl, _, _ := newTool(synth(), "")
	specs, err := tl.buildSpecs("/o", true, "false", "-X a=b", []string{"p-y", "core-bin"})
	if err != nil {
		t.Fatal(err)
	}
	if len(specs) != 2 || specs[0].Module != "." || specs[1].Module != "bin/p-y" {
		t.Fatalf("specs %+v", specs)
	}
	want := []string{"build", "-trimpath", "-buildvcs=false", "-ldflags", "-X a=b", "-o", filepath.Join("/o", "core-bin"), "./app/core-bin"}
	if !slices.Equal(specs[0].Args, want) {
		t.Errorf("args %v", specs[0].Args)
	}
	if !slices.Contains(specs[0].Env, "CGO_ENABLED=0") {
		t.Errorf("env %v", specs[0].Env)
	}
	tl.goos = "windows"
	specs, _ = tl.buildSpecs("/o", false, "", "", []string{"p-x"})
	if got := specs[0].Args; got[len(got)-2] != filepath.Join("/o", "p-x.exe") || slices.Contains(got, "-trimpath") {
		t.Errorf("windows args %v", got)
	}
	if _, err := tl.buildSpecs("/o", false, "", "", []string{"nope"}); err == nil {
		t.Error("unknown binary accepted")
	}
}

func TestGenBuilds(t *testing.T) {
	got := genBuilds(synth())
	if strings.Contains(got, "p-y") {
		t.Error("an unreleased binary is in the block")
	}
	for _, want := range []string{
		"  - id: core-bin\n    main: ./app/core-bin\n    binary: core-bin\n",
		"    goos: [linux, darwin, windows]\n    goarch: [amd64, arm64]\n",
		"  - id: p-x\n    dir: bin/p-x\n    main: .\n    binary: p-x\n",
		"    goos: [linux]\n    goarch: [amd64, arm64]\n",
		".prerelease={{ .Prerelease }} -X extra.v=1\n",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("block lacks %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "dir: .") {
		t.Error("the root module has a dir line")
	}
}

// A binary built on the release Go gets the toolchain pinned in its
// goreleaser env, and only such a binary.
func TestGenBuildsPinsTheReleaseGo(t *testing.T) {
	r := synth()
	r.Binaries[1].GoToolchain = modules.ToolchainRelease
	got := genBuilds(r)
	pin := "      - GOTOOLCHAIN=go" + modules.ReleaseGo + "\n"
	if n := strings.Count(got, pin); n != 1 {
		t.Fatalf("%d pins, want 1:\n%s", n, got)
	}
	i := strings.Index(got, "  - id: p-x\n")
	if j := strings.Index(got, pin); j < i || j > i+len(got[i:]) {
		t.Errorf("the pin is not in p-x's entry:\n%s", got)
	}
	if strings.Contains(genBuilds(synth()), "GOTOOLCHAIN") {
		t.Error("a pin without a release Go binary")
	}
}

func TestWithBuilds(t *testing.T) {
	file := "a: 1\nbuilds:\n" + beginMarker + "\n  - id: old\n" + endMarker + "\nz: 2\n"
	got, err := withBuilds(file, "  - id: new\n")
	if err != nil {
		t.Fatal(err)
	}
	if want := "a: 1\nbuilds:\n" + beginMarker + "\n  - id: new\n" + endMarker + "\nz: 2\n"; got != want {
		t.Errorf("got %q", got)
	}
	if _, err := withBuilds("builds:\n", ""); err == nil {
		t.Error("a file without markers was accepted")
	}
}

func TestParseGoMod(t *testing.T) {
	g := parseGoMod(`module example.com/m // c

go 1.26.0

require a.b/c v1.2.3
require (
	d.e/f v0.1.0 // indirect
	g.h/i v2.0.0
)

replace a.b/c => ../c
replace (
	d.e/f v0.1.0 => ./f
)
`)
	if g.Module != "example.com/m" || g.Go != "1.26.0" || len(g.Requires) != 3 || g.Requires["g.h/i"] != "v2.0.0" ||
		g.Replaces["a.b/c"] != "../c" || g.Replaces["d.e/f"] != "./f" {
		t.Errorf("parsed %+v", g)
	}
}

// writeTree writes files (slash path -> content) under dir.
func writeTree(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for p, c := range files {
		full := filepath.Join(dir, filepath.FromSlash(p))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(c), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func mod(path, goLine, extra string) string {
	return "module " + path + "\n\ngo " + goLine + "\n" + extra
}

func TestCheckModules(t *testing.T) {
	api := modules.Root + "/api"
	good := map[string]string{
		"go.mod":            mod(modules.Root, "1.26.0", "require "+api+" v0.0.0-1\nreplace "+api+" => ./api\n"),
		"api/go.mod":        mod(api, "1.26.0", ""),
		"bin/p-x/go.mod":    mod(modules.Root+"/bin/p-x", "1.26.0", "require "+api+" v0.0.0-1\nreplace "+api+" => ../../api\n"),
		"bin/p-y/go.mod":    mod(modules.Root+"/bin/p-y", "1.26.0", "require "+api+" v0.0.0-1\nreplace "+api+" => ../../api\n"),
		"x/testdata/go.mod": "module ignored\n",
	}
	cases := []struct {
		name  string
		edit  func(map[string]string)
		wants string // substring of a problem, "" for none
	}{
		{"clean", func(map[string]string) {}, ""},
		{"go line differs", func(f map[string]string) {
			f["bin/p-y/go.mod"] = strings.Replace(f["bin/p-y/go.mod"], "1.26.0", "1.26.3", 1)
		}, "go line"},
		{"plugin requires root", func(f map[string]string) { f["bin/p-x/go.mod"] += "require " + modules.Root + " v1.0.0\n" }, "may require only the SDK"},
		{"the API module requires a plugin", func(f map[string]string) { f["api/go.mod"] += "require " + modules.Root + "/bin/p-x v1.0.0\n" }, "the SDK requires"},
		{"stray replace", func(f map[string]string) { f["bin/p-x/go.mod"] += "replace " + modules.Root + "/bin/p-y => ../p-y\n" }, "unexpected replace"},
		{"wrong replace path", func(f map[string]string) {
			f["bin/p-x/go.mod"] = strings.Replace(f["bin/p-x/go.mod"], "=> ../../api", "=> ../api", 1)
		}, "replace of the SDK goes to"},
		{"api versions differ", func(f map[string]string) {
			f["bin/p-y/go.mod"] = strings.Replace(f["bin/p-y/go.mod"], "v0.0.0-1", "v0.0.0-2", 1)
		}, "others at"},
		{"unregistered go.mod", func(f map[string]string) { f["bin/p-z/go.mod"] = mod(modules.Root+"/bin/p-z", "1.26.0", "") }, "not in the registry"},
		{"third-party replace in a plugin", func(f map[string]string) {
			f["bin/p-x/go.mod"] += "require golang.org/x/sys v0.50.0\nreplace golang.org/x/sys => golang.org/x/sys v0.49.0\n"
		}, "unexpected replace of golang.org/x/sys"},
		{"third-party replace in the root", func(f map[string]string) { f["go.mod"] += "replace example.com/dep => ../dep\n" }, "unexpected replace of example.com/dep"},
		{"plugin without the SDK replace", func(f map[string]string) {
			f["bin/p-y/go.mod"] = mod(modules.Root+"/bin/p-y", "1.26.0", "require "+api+" v0.0.0-1\n")
		}, "no replace directive for the SDK"},
		{"root without the SDK replace", func(f map[string]string) { f["go.mod"] = mod(modules.Root, "1.26.0", "require "+api+" v0.0.0-1\n") }, "no replace directive for the SDK"},
		{"root without the SDK", func(f map[string]string) { f["go.mod"] = mod(modules.Root, "1.26.0", "") }, "does not require the SDK"},
		{"missing go.mod", func(f map[string]string) { delete(f, "bin/p-y/go.mod") }, "no go.mod"},
		{"wrong module path", func(f map[string]string) {
			f["bin/p-y/go.mod"] = strings.Replace(f["bin/p-y/go.mod"], "bin/p-y", "bin/p-q", 1)
		}, "module is"},
		{"plugin without the SDK", func(f map[string]string) { f["bin/p-y/go.mod"] = mod(modules.Root+"/bin/p-y", "1.26.0", "") }, "does not require the SDK"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			files := map[string]string{}
			for k, v := range good {
				files[k] = v
			}
			c.edit(files)
			dir := t.TempDir()
			writeTree(t, dir, files)
			tl, _, _ := newTool(synth(), dir)
			got := strings.Join(tl.checkModules(), "\n")
			if c.wants == "" && got != "" || c.wants != "" && !strings.Contains(got, c.wants) {
				t.Errorf("problems %q, want %q", got, c.wants)
			}
		})
	}
}

func TestCheckDependabot(t *testing.T) {
	ok := "version: 2\nupdates:\n  - package-ecosystem: gomod\n    directories: [\"/\", \"/api\", \"/bin/*\"]\n    groups:\n      go:\n        patterns: [\"*\"]\n    ignore:\n      - dependency-name: \"" + modules.Root + "/*\"\n"
	for name, c := range map[string]struct{ file, want string }{
		"clean":      {ok, ""},
		"no plugins": {strings.Replace(ok, ", \"/bin/*\"", "", 1), "/bin/p-x"},
		"no group":   {strings.Replace(ok, "go:", "other:", 1), "group"},
		"no ignore":  {strings.Replace(ok, modules.Root+"/*", "x", 1), "ignore"},
		"single dir": {strings.Replace(ok, `directories: ["/", "/api", "/bin/*"]`, "directory: \"/\"", 1), "/api"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			writeTree(t, dir, map[string]string{".github/dependabot.yml": c.file})
			tl, _, _ := newTool(synth(), dir)
			got := strings.Join(tl.checkDependabot(), "\n")
			if c.want == "" && got != "" || c.want != "" && !strings.Contains(got, c.want) {
				t.Errorf("problems %q, want %q", got, c.want)
			}
		})
	}
}

// TestGoRunsInEveryModule runs a real go command across a synthetic
// repository: output stays on stdout, headers go to stderr, a failing module
// does not stop the others and makes the command fail.
func TestGoRunsInEveryModule(t *testing.T) {
	dir := t.TempDir()
	r := synth()
	r.Binaries = nil
	writeTree(t, dir, map[string]string{
		"go.mod":         mod(modules.Root, "1.26.0", ""),
		"a.go":           "package core\n",
		"api/go.mod":     mod(modules.Root+"/api", "1.26.0", ""),
		"api/a.go":       "package api\n",
		"bin/p-x/go.mod": mod(modules.Root+"/bin/p-x", "1.26.0", ""),
		"bin/p-x/a.go":   "package main\nfunc main() { var unused int }\n",
		"bin/p-y/go.mod": mod(modules.Root+"/bin/p-y", "1.26.0", ""),
		"bin/p-y/a.go":   "package main\nfunc main() {}\n",
	})
	tl, out, errb := newTool(r, dir)
	if err := tl.run([]string{"go", "vet", "./..."}); err == nil {
		t.Fatal("go vet over a broken module succeeded")
	}
	for _, h := range []string{"== .\n", "== api\n", "== bin/p-x\n", "== bin/p-y\n"} {
		if !strings.Contains(errb.String(), h) {
			t.Errorf("stderr lacks header %q", h)
		}
	}
	if !strings.Contains(errb.String(), "declared and not used") {
		t.Errorf("the failing module's output is missing: %q", errb.String())
	}
	out.Reset()
	if err := tl.run([]string{"go", "list", "./..."}); err != nil {
		t.Fatal(err)
	}
	got := strings.Fields(out.String())
	for _, want := range []string{modules.Root, modules.Root + "/api", modules.Root + "/bin/p-x", modules.Root + "/bin/p-y"} {
		if !slices.Contains(got, want) {
			t.Errorf("stdout lacks %s: %q", want, out.String())
		}
	}
	if strings.Contains(out.String(), "==") {
		t.Error("a header went to stdout")
	}
	tl2, out2, _ := newTool(r, dir)
	if err := tl2.run([]string{"go", "list", "--", "./bin/p-y"}); err != nil || strings.TrimSpace(out2.String()) != modules.Root+"/bin/p-y" {
		t.Errorf("routed go list: %v %q", err, out2.String())
	}
}

func TestBuildRuns(t *testing.T) {
	dir := t.TempDir()
	r := synth()
	r.Binaries = r.Binaries[1:2]
	writeTree(t, dir, map[string]string{
		"go.mod":         mod(modules.Root, "1.26.0", ""),
		"bin/p-x/go.mod": mod(modules.Root+"/bin/p-x", "1.26.0", ""),
		"bin/p-x/a.go":   "package main\nfunc main() {}\n",
	})
	tl, _, _ := newTool(r, dir)
	outDir := filepath.Join(dir, "out")
	if err := tl.run([]string{"build", "-o", outDir, "-trimpath", "-buildvcs=false"}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(outDir, "p-x")); err != nil {
		t.Error(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "bin", "p-x", "p-x")); err == nil {
		t.Error("a binary landed in the module directory")
	}
}

func TestReleaseGoLiterals(t *testing.T) {
	flow := func(v string) string {
		return "jobs:\n  a:\n    steps:\n      - uses: x\n        with:\n          go-version: " + v + " # note\n          cache: false\n"
	}
	for name, c := range map[string]struct {
		files map[string]string
		want  string
	}{
		"clean": {map[string]string{
			".github/workflows/release.yml": flow(`"` + modules.ReleaseGo + `"`),
			".github/workflows/test.yml":    flow("stable") + flow("${{ matrix.go }}") + flow(`"`+modules.ReleaseGo+`"`),
		}, ""},
		"release differs": {map[string]string{".github/workflows/release.yml": flow(`"1.0.1"`)}, "release.yml: go-version 1.0.1"},
		"test differs": {map[string]string{
			".github/workflows/release.yml": flow(`"` + modules.ReleaseGo + `"`),
			".github/workflows/test.yml":    flow(`"1.0.1"`),
		}, "test.yml: go-version 1.0.1"},
		"no release file":   {map[string]string{".github/workflows/test.yml": flow("stable")}, "release.yml: missing"},
		"release not fixed": {map[string]string{".github/workflows/release.yml": flow("stable")}, "no fixed go-version"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			writeTree(t, dir, c.files)
			tl, _, _ := newTool(synth(), dir)
			got := strings.Join(tl.checkReleaseGo(), "\n")
			if c.want == "" && got != "" || c.want != "" && !strings.Contains(got, c.want) {
				t.Errorf("problems %q, want %q", got, c.want)
			}
		})
	}
}

func TestGoLineAboveReleaseGo(t *testing.T) {
	api := modules.Root + "/api"
	dir := t.TempDir()
	writeTree(t, dir, map[string]string{
		"go.mod":         mod(modules.Root, "1.26.3", "require "+api+" v0.0.0-1\nreplace "+api+" => ./api\n"),
		"api/go.mod":     mod(api, "1.26.3", ""),
		"bin/p-x/go.mod": mod(modules.Root+"/bin/p-x", "1.99.0", "require "+api+" v0.0.0-1\nreplace "+api+" => ../../api\n"),
		"bin/p-y/go.mod": mod(modules.Root+"/bin/p-y", "1.26.3", "require "+api+" v0.0.0-1\nreplace "+api+" => ../../api\n"),
	})
	tl, _, _ := newTool(synth(), dir)
	got := strings.Join(tl.checkModules(), "\n")
	if !strings.Contains(got, "bin/p-x/go.mod: go line 1.99.0 is above ReleaseGo") {
		t.Errorf("problems %q", got)
	}
	if strings.Contains(got, "bin/p-y/go.mod: go line 1.26.3 is above") {
		t.Errorf("a go line below ReleaseGo was refused: %q", got)
	}
}

// TestReleaseOnlyModuleIsSkippedOffReleaseGo runs go commands over a
// registry whose plugin is built on the release Go only, as a tool on
// another Go sees it: that module is left out, and so are its binaries in a
// build, but go mod commands still run there.
func TestReleaseOnlyModuleIsSkippedOffReleaseGo(t *testing.T) {
	dir := t.TempDir()
	r := synth()
	r.Binaries = []modules.Binary{{Name: "p-y", Module: "bin/p-y", Main: ".", Platforms: modules.Platforms, GoToolchain: modules.ToolchainRelease}}
	writeTree(t, dir, map[string]string{
		"go.mod":         mod(modules.Root, "1.26.3", ""),
		"api/go.mod":     mod(modules.Root+"/api", "1.26.3", ""),
		"bin/p-x/go.mod": mod(modules.Root+"/bin/p-x", "1.26.3", ""),
		"bin/p-y/go.mod": mod(modules.Root+"/bin/p-y", "1.26.3", ""),
		"bin/p-y/a.go":   "package main\nfunc main() {}\n",
	})
	list := func(version string, args ...string) (string, string) {
		tl, out, errb := newTool(r, dir)
		tl.version = version
		if err := tl.run(args); err != nil {
			t.Fatal(err)
		}
		return out.String(), errb.String()
	}
	out, errb := list("go1.0.1", "go", "list", "-m")
	if strings.Contains(out, "bin/p-y") || !strings.Contains(errb, "== bin/p-y: skipped") {
		t.Errorf("off the release Go: stdout %q, stderr %q", out, errb)
	}
	out, errb = list("go"+modules.ReleaseGo, "go", "list", "-m")
	if !strings.Contains(out, "bin/p-y") || strings.Contains(errb, "skipped") {
		t.Errorf("on the release Go: stdout %q, stderr %q", out, errb)
	}
	out, errb = list("go1.0.1", "go", "list", "--", "./bin/p-y")
	if out != "" || !strings.Contains(errb, "skipped") {
		t.Errorf("a routed command: stdout %q, stderr %q", out, errb)
	}
	t.Setenv(modules.RequireReleaseGoEnv, "1")
	tl, _, _ := newTool(r, dir)
	tl.version = "go1.0.1"
	if err := tl.run([]string{"go", "list", "-m"}); err == nil || !strings.Contains(err.Error(), modules.RequireReleaseGoEnv) {
		t.Errorf("a skip with the release Go required: %v", err)
	}
	tl, _, _ = newTool(r, dir)
	tl.version = "go1.0.1"
	if err := tl.run([]string{"go", "mod", "edit", "-print"}); err != nil {
		t.Errorf("go mod with the release Go required: %v", err)
	}
	t.Setenv(modules.RequireReleaseGoEnv, "")
	_, errb = list("go1.0.1", "go", "mod", "edit", "-print")
	if strings.Contains(errb, "skipped") {
		t.Errorf("go mod was skipped: %q", errb)
	}
	outDir := filepath.Join(dir, "out")
	_, errb = list("go1.0.1", "build", "-o", outDir)
	if _, err := os.Stat(filepath.Join(outDir, "p-y")); err == nil || !strings.Contains(errb, "skipped") {
		t.Errorf("a build off the release Go: %v %q", err, errb)
	}
}

func TestLinkedGoLineProblem(t *testing.T) {
	rel := modules.Binary{Name: "p", GoToolchain: modules.ToolchainRelease}
	std := modules.Binary{Name: "q"}
	for _, c := range []struct {
		b       modules.Binary
		goLine  string
		problem bool
	}{
		{rel, "1.26.3", false},
		{rel, modules.ReleaseGo, false},
		{rel, "1.99.0", true},
		{rel, "1.100", true},
		{std, "1.99.0", false},
	} {
		got := linkedGoLineProblem(c.b, "example.com/m", "v1.0.0", c.goLine)
		if (got != "") != c.problem {
			t.Errorf("%s with go line %s: %q", c.b.Name, c.goLine, got)
		}
	}
}
