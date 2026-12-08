package modules

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// synth is a registry with invented directories that no package move touches.
var synth = Registry{
	Modules: []Module{
		{Dir: ".", Kind: KindCore},
		{Dir: "api", Kind: KindAPI},
		{Dir: "bin/p-x", Kind: KindPlugin},
		{Dir: "bin/p-y", Kind: KindPlugin},
	},
}

func TestOwner(t *testing.T) {
	cases := []struct {
		in, dir, rest string
	}{
		{"api/sub/x.go", "api", "sub/x.go"},
		{`api\sub\x.go`, "api", "sub/x.go"},
		{"./api/sub", "api", "sub"},
		{"api", "api", ""},
		{"bin/p-x/sub/y", "bin/p-x", "sub/y"},
		{"bin/p-y", "bin/p-y", ""},
		{"bin/p-z/y", ".", "bin/p-z/y"},
		{"core/z", ".", "core/z"},
		{"apix/y", ".", "apix/y"},
	}
	for _, c := range cases {
		m, rest, ok := synth.Owner(c.in)
		if !ok || m.Dir != c.dir || rest != c.rest {
			t.Errorf("Owner(%q) = %q, %q, %v; want %q, %q", c.in, m.Dir, rest, ok, c.dir, c.rest)
		}
	}
	if _, _, ok := (Registry{}).Owner("x"); ok {
		t.Error("an empty registry owns a path")
	}
}

func TestModulePath(t *testing.T) {
	if got := (Module{Dir: "."}).Path(); got != Root {
		t.Errorf("root path %q", got)
	}
	if got := (Module{Dir: "bin/p-x"}).Path(); got != Root+"/bin/p-x" {
		t.Errorf("path %q", got)
	}
}

func TestInRepo(t *testing.T) {
	for p, want := range map[string]bool{
		Root:                   true,
		Root + "/api":          true,
		Root + "x":             false,
		"example.com/other":    false,
		"go.yaml.in/yaml/v3":   false,
		Root[:len(Root)-1]:     false,
		Root + "/bin/p-x/more": true,
	} {
		if InRepo(p) != want {
			t.Errorf("InRepo(%q) = %v, want %v", p, !want, want)
		}
	}
}

func TestReleasedAndKind(t *testing.T) {
	r := Registry{
		Modules: synth.Modules,
		Binaries: []Binary{
			{Name: "a", Module: ".", Released: true},
			{Name: "b", Module: "bin/p-x"},
			{Name: "c", Module: "bin/p-y", Released: true},
		},
	}
	var got []string
	for _, b := range r.Released() {
		got = append(got, b.Name)
	}
	if !slices.Equal(got, []string{"a", "c"}) {
		t.Errorf("Released = %v", got)
	}
	if n := len(r.ByKind(KindPlugin)); n != 2 {
		t.Errorf("plugin modules = %d", n)
	}
	if n := len(r.ByKind("")); n != 4 {
		t.Errorf("all modules = %d", n)
	}
	if _, ok := r.Find("b"); !ok {
		t.Error("Find b")
	}
	if _, ok := r.Find("zz"); ok {
		t.Error("Find zz")
	}
}

func TestReleaseOnlyAndSkip(t *testing.T) {
	r := Registry{
		Modules: synth.Modules,
		Binaries: []Binary{
			{Name: "a", Module: ".", GoToolchain: ToolchainRelease},
			{Name: "b", Module: "bin/p-x", GoToolchain: ToolchainRelease},
			{Name: "c", Module: "bin/p-x"},
			{Name: "d", Module: "bin/p-y", GoToolchain: ToolchainRelease},
		},
	}
	for dir, want := range map[string]bool{".": true, "bin/p-x": false, "bin/p-y": true, "api": false} {
		if got := r.ReleaseOnly(dir); got != want {
			t.Errorf("ReleaseOnly(%q) = %v, want %v", dir, got, want)
		}
	}
	for _, c := range []struct {
		dir, goVersion string
		skip           bool
	}{
		{"bin/p-y", "go" + ReleaseGo, false},
		{"bin/p-y", "go1.0.1", true},
		{"bin/p-y", "", true},
		{"bin/p-x", "go1.0.1", false},
		{"api", "go1.0.1", false},
	} {
		if got := r.SkipOnGo(c.dir, c.goVersion); got != c.skip {
			t.Errorf("SkipOnGo(%q, %q) = %v, want %v", c.dir, c.goVersion, got, c.skip)
		}
	}
	if !regexp.MustCompile(`^\d+\.\d+\.\d+$`).MatchString(ReleaseGo) {
		t.Errorf("ReleaseGo %q is not a three-part version", ReleaseGo)
	}
}

// TestRepository checks properties of the real registry, never a literal path.
func TestRepository(t *testing.T) {
	root, err := RepoRoot()
	if err != nil {
		t.Fatal(err)
	}
	if Repo.Modules[0].Dir != "." {
		t.Error("the root module must come first")
	}
	mods := map[string]bool{}
	for _, m := range Repo.Modules {
		if mods[m.Dir] {
			t.Errorf("module %q twice", m.Dir)
		}
		mods[m.Dir] = true
		if m.Kind == "" {
			t.Errorf("module %q has no kind", m.Dir)
		}
	}
	names := map[string]bool{}
	for _, b := range Repo.Binaries {
		if names[b.Name] {
			t.Errorf("binary %q twice", b.Name)
		}
		names[b.Name] = true
		if !mods[b.Module] {
			t.Errorf("binary %q is in unknown module %q", b.Name, b.Module)
		}
		for _, p := range b.Platforms {
			if !slices.Contains(Platforms, p) {
				t.Errorf("binary %q: platform %q is not a Warren platform", b.Name, p)
			}
		}
		dir := filepath.Join(root, filepath.FromSlash(b.Module), filepath.FromSlash(b.Main))
		files, _ := filepath.Glob(filepath.Join(dir, "*.go"))
		if len(files) == 0 {
			t.Errorf("binary %q: main %q has no Go files", b.Name, b.Main)
		}
		if b.GoToolchain != "" && b.GoToolchain != ToolchainRelease {
			t.Errorf("binary %q: GoToolchain %q is neither empty nor %q", b.Name, b.GoToolchain, ToolchainRelease)
		}
		if b.Template != "" {
			if _, err := os.Stat(filepath.Join(root, filepath.FromSlash(b.Module), filepath.FromSlash(b.Template))); err != nil {
				t.Errorf("binary %q: template: %v", b.Name, err)
			}
		}
	}
	// Released equals the goreleaser build ids, in order.
	data, err := os.ReadFile(filepath.Join(root, ".goreleaser.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, m := range regexp.MustCompile(`(?m)^  - id: (\S+)$`).FindAllStringSubmatch(builds(string(data)), -1) {
		ids = append(ids, m[1])
	}
	var rel []string
	for _, b := range Repo.Released() {
		rel = append(rel, b.Name)
	}
	if !slices.Equal(ids, rel) {
		t.Errorf("goreleaser build ids %v, registry released %v", ids, rel)
	}
}

// builds returns the builds: block of a goreleaser file.
func builds(s string) string {
	_, rest, _ := strings.Cut(s, "\nbuilds:\n")
	block, _, _ := strings.Cut(rest, "\narchives:")
	return block
}

func TestSkipDecisionAndRequirement(t *testing.T) {
	r := Registry{Modules: synth.Modules, Binaries: []Binary{{Name: "d", Module: "bin/p-y", GoToolchain: ToolchainRelease}}}
	for _, c := range []struct {
		dir, goVersion string
		require        bool
		skip, err      bool
	}{
		{"bin/p-y", "go1.0.1", false, true, false},
		{"bin/p-y", "go1.0.1", true, false, true},
		{"bin/p-y", "go" + ReleaseGo, true, false, false},
		{"api", "go1.0.1", true, false, false},
	} {
		skip, err := r.SkipDecision(c.dir, c.goVersion, c.require)
		if skip != c.skip || (err != nil) != c.err {
			t.Errorf("SkipDecision(%q, %q, %v) = %v, %v", c.dir, c.goVersion, c.require, skip, err)
		}
	}
	t.Setenv(RequireReleaseGoEnv, "")
	if RequireReleaseGo() {
		t.Error("required with the variable empty")
	}
	t.Setenv(RequireReleaseGoEnv, "1")
	if !RequireReleaseGo() {
		t.Error("not required with the variable 1")
	}
}
