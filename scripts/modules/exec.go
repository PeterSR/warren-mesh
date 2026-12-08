package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/modules"
)

// spec is one child process: a program run in a module directory.
type spec struct {
	Module string   // Module.Dir, for the header
	Name   string   // program
	Args   []string // arguments
	Env    []string // added to the environment
}

func (t *tool) list(args []string) error {
	fs := flag.NewFlagSet("list", flag.ContinueOnError)
	fs.SetOutput(t.stderr)
	kind := fs.String("kind", "", "core, api or plugin")
	if err := fs.Parse(args); err != nil {
		return err
	}
	for _, m := range t.reg.ByKind(modules.Kind(*kind)) {
		fmt.Fprintln(t.stdout, m.Dir)
	}
	return nil
}

func (t *tool) binaries(args []string) error {
	fs := flag.NewFlagSet("binaries", flag.ContinueOnError)
	fs.SetOutput(t.stderr)
	released := fs.Bool("released", false, "only the binaries goreleaser builds")
	if err := fs.Parse(args); err != nil {
		return err
	}
	for _, b := range t.reg.Binaries {
		if *released && !b.Released {
			continue
		}
		fmt.Fprintf(t.stdout, "%s\t%s\t%s\t%s\n", b.Name, b.Module, b.Main, strings.Join(b.Platforms, ","))
	}
	return nil
}

// route splits package patterns (repository-relative or full import paths)
// by owning module and rewrites them module-relative. The modules come back
// in registry order.
func route(r modules.Registry, patterns []string) ([]string, map[string][]string, error) {
	out := map[string][]string{}
	for _, p := range patterns {
		rel := p
		if modules.InRepo(p) {
			rel = strings.TrimPrefix(strings.TrimPrefix(p, modules.Root), "/")
		} else if q := strings.ReplaceAll(p, `\`, "/"); !strings.HasPrefix(q, "./") {
			return nil, nil, fmt.Errorf("pattern %q is neither repository-relative nor in the repository", p)
		}
		m, sub, ok := r.Owner(rel)
		if !ok {
			return nil, nil, fmt.Errorf("no module owns %q", p)
		}
		switch sub {
		case "":
			sub = "."
		case "...":
			sub = "./..."
		default:
			sub = "./" + sub
		}
		out[m.Dir] = append(out[m.Dir], sub)
	}
	var order []string
	for _, m := range r.Modules {
		if _, ok := out[m.Dir]; ok {
			order = append(order, m.Dir)
		}
	}
	return order, out, nil
}

// plan returns the children for "<prog> <args>": every module when there is
// no "--", else one per module that owns a pattern after it.
//
// A module whose binaries are all built on ReleaseGo only is skipped, with a
// line on stderr, when the Go in use is another (see skipped). A go mod
// command is the exception: it needs no particular Go.
func (t *tool) plan(prog string, args []string) ([]spec, error) {
	env := t.childEnv()
	i := slices.Index(args, "--")
	if i < 0 {
		var out []spec
		for _, m := range t.reg.Modules {
			skip, err := t.skipped(m.Dir, prog, args)
			if err != nil {
				return nil, err
			}
			if skip {
				continue
			}
			out = append(out, spec{Module: m.Dir, Name: prog, Args: args, Env: env})
		}
		return out, nil
	}
	order, byMod, err := route(t.reg, args[i+1:])
	if err != nil {
		return nil, err
	}
	if len(byMod) == 0 {
		return nil, errors.New("no package patterns after --")
	}
	var out []spec
	for _, dir := range order {
		skip, err := t.skipped(dir, prog, args[:i])
		if err != nil {
			return nil, err
		}
		if skip {
			continue
		}
		a := append(slices.Clone(args[:i]), byMod[dir]...)
		out = append(out, spec{Module: dir, Name: prog, Args: a, Env: env})
	}
	return out, nil
}

// skipped reports whether a module is left out of a command because it is
// built on ReleaseGo only and the Go in use is not that, and says so on
// stderr. go mod commands run everywhere. Where the environment says the
// release Go is required (modules.RequireReleaseGoEnv), a skip is an error
// instead, so that a job that must test the module cannot pass by testing
// nothing.
func (t *tool) skipped(dir, prog string, args []string) (bool, error) {
	if filepath.Base(prog) == "go" && len(args) > 0 && args[0] == "mod" {
		return false, nil
	}
	if !t.reg.ReleaseOnly(dir) {
		return false, nil
	}
	v := t.goVersion()
	if skip, err := t.reg.SkipDecision(dir, v, modules.RequireReleaseGo()); !skip {
		return false, err
	}
	fmt.Fprintf(t.stderr, "== %s: skipped, it is built and tested on go%s only (this is %s)\n", dir, modules.ReleaseGo, v)
	return true, nil
}

// goVersion is the Go the children run: go env GOVERSION at the repository
// root, read once (a test sets the field instead).
func (t *tool) goVersion() string {
	if t.version == "" {
		cmd := exec.Command("go", "env", "GOVERSION")
		cmd.Dir = t.root
		cmd.Env = append(os.Environ(), "GOWORK=off")
		out, _ := cmd.Output()
		t.version = strings.TrimSpace(string(out))
	}
	return t.version
}

// childEnv is what every child gets: the workspace off, and the target set
// only on the child (never on the tool itself).
func (t *tool) childEnv() []string {
	env := []string{"GOWORK=off"}
	if t.goos != "" {
		env = append(env, "GOOS="+t.goos)
	}
	if t.goarch != "" {
		env = append(env, "GOARCH="+t.goarch)
	}
	return env
}

func (t *tool) goCmd(args []string) error {
	if len(args) == 0 {
		return errors.New("go: no arguments")
	}
	specs, err := t.plan("go", args)
	if err != nil {
		return err
	}
	return t.runAll(specs)
}

func (t *tool) toolCmd(args []string) error {
	if len(args) == 0 {
		return errors.New("tool: no tool name")
	}
	name, rest := args[0], args[1:]
	pin, ok := modules.Tools[name]
	if !ok {
		return fmt.Errorf("tool: unknown tool %q", name)
	}
	dir, err := os.MkdirTemp("", "modules-tool-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	// The tool is built for the host, whatever -goos and -goarch say
	// (they apply to its runs only).
	inst := exec.Command("go", "install", pin)
	inst.Dir = t.root
	inst.Env = append(os.Environ(), "GOWORK=off", "GOBIN="+dir, "GOOS="+hostGOOS(), "GOARCH="+hostGOARCH())
	inst.Stdout, inst.Stderr = t.stderr, t.stderr
	if err := inst.Run(); err != nil {
		return fmt.Errorf("tool: installing %s: %w", pin, err)
	}
	specs, err := t.plan(filepath.Join(dir, name), rest)
	if err != nil {
		return err
	}
	return t.runAll(specs)
}

func (t *tool) build(args []string) error {
	fs := flag.NewFlagSet("build", flag.ContinueOnError)
	fs.SetOutput(t.stderr)
	out := fs.String("o", "", "output directory")
	trim := fs.Bool("trimpath", false, "pass -trimpath")
	vcs := fs.String("buildvcs", "", "pass -buildvcs=<value> when given")
	ldflags := fs.String("ldflags", "", "pass -ldflags")
	goos := fs.String("goos", t.goos, "target os")
	goarch := fs.String("goarch", t.goarch, "target arch")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *out == "" {
		return errors.New("build: -o <dir> is required")
	}
	abs, err := filepath.Abs(*out)
	if err != nil {
		return err
	}
	t.goos, t.goarch = *goos, *goarch
	specs, err := t.buildSpecs(abs, *trim, *vcs, *ldflags, fs.Args())
	if err != nil {
		return err
	}
	if err := os.MkdirAll(abs, 0o755); err != nil {
		return err
	}
	return t.runAll(specs)
}

// buildSpecs plans one go build per binary (all of them without names).
// CGO is always off, as in the release builds.
func (t *tool) buildSpecs(outDir string, trim bool, vcs, ldflags string, names []string) ([]spec, error) {
	for _, n := range names {
		if _, ok := t.reg.Find(n); !ok {
			return nil, fmt.Errorf("build: unknown binary %q", n)
		}
	}
	env := append(t.childEnv(), "CGO_ENABLED=0")
	suffix := ""
	if t.goos == "windows" || (t.goos == "" && hostGOOS() == "windows") {
		suffix = ".exe"
	}
	var out []spec
	for _, b := range t.reg.Binaries {
		if len(names) > 0 && !slices.Contains(names, b.Name) {
			continue
		}
		skip, err := t.skipped(b.Module, "go", []string{"build"})
		if err != nil {
			return nil, err
		}
		if skip {
			continue
		}
		a := []string{"build"}
		if trim {
			a = append(a, "-trimpath")
		}
		if vcs != "" {
			a = append(a, "-buildvcs="+vcs)
		}
		if ldflags != "" {
			a = append(a, "-ldflags", ldflags)
		}
		a = append(a, "-o", filepath.Join(outDir, b.Name+suffix), b.Main)
		out = append(out, spec{Module: b.Module, Name: "go", Args: a, Env: env})
	}
	return out, nil
}

// runAll runs the children in order, continues after a failure and reports
// how many failed.
func (t *tool) runAll(specs []spec) error {
	failed := 0
	for _, s := range specs {
		fmt.Fprintf(t.stderr, "== %s\n", s.Module)
		if err := t.runOne(s, t.stdout, t.stderr); err != nil {
			fmt.Fprintf(t.stderr, "== %s: %v\n", s.Module, err)
			failed++
		}
	}
	if failed > 0 {
		return fmt.Errorf("%d of %d modules failed", failed, len(specs))
	}
	return nil
}

func (t *tool) runOne(s spec, stdout, stderr io.Writer) error {
	cmd := exec.Command(s.Name, s.Args...)
	cmd.Dir = filepath.Join(t.root, filepath.FromSlash(s.Module))
	cmd.Env = append(os.Environ(), s.Env...)
	cmd.Stdout, cmd.Stderr = stdout, stderr
	return cmd.Run()
}

func hostGOOS() string   { return goEnv("GOHOSTOS") }
func hostGOARCH() string { return goEnv("GOHOSTARCH") }

func goEnv(name string) string {
	out, err := exec.Command("go", "env", name).Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}
