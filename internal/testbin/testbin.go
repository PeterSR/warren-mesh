// Package testbin builds the repository's registered binaries for tests and
// finds their templates, from the module registry (internal/modules), so a
// test does not name a path that a module split would change.
package testbin

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/modules"
)

// PrebuiltEnv names a directory that holds binaries built beforehand, for
// running a compiled test on a host without Go. A binary found there is
// copied instead of built.
const PrebuiltEnv = "WARREN_E2E_PREBUILT"

// ErrNeedsReleaseGo is what BuildRealTo returns for a binary that is built on
// modules.ReleaseGo only when the Go in use is another.
var ErrNeedsReleaseGo = errors.New("testbin: the binary is built on the release Go only")

// Build builds the named registry binaries into dir, as dir/<name>
// (<name>.exe on Windows), and fails the test if it cannot. A binary marked
// RootTestStub is not built here, so that root tests do not compile what is
// large or needs the release Go: the stub that stands in for it is not built
// yet, and Build fails for it. BuildReal builds it.
func Build(t testing.TB, ctx context.Context, dir string, names ...string) {
	t.Helper()
	if err := BuildTo(ctx, dir, names...); err != nil {
		t.Fatal(err)
	}
}

// BuildTo is Build for code without a test, such as TestMain.
func BuildTo(ctx context.Context, dir string, names ...string) error {
	return buildTo(ctx, dir, false, names)
}

// BuildReal builds the named registry binaries as Build does, a RootTestStub
// binary included, and always the real one. A test of a binary that is built
// on the release Go only is skipped on any other Go.
func BuildReal(t testing.TB, ctx context.Context, dir string, names ...string) {
	t.Helper()
	err := BuildRealTo(ctx, dir, names...)
	if errors.Is(err, ErrNeedsReleaseGo) {
		if modules.RequireReleaseGo() {
			t.Fatalf("%v (%s is set)", err, modules.RequireReleaseGoEnv)
		}
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
}

// BuildRealTo is BuildReal for code without a test.
func BuildRealTo(ctx context.Context, dir string, names ...string) error {
	return buildTo(ctx, dir, true, names)
}

func buildTo(ctx context.Context, dir string, real bool, names []string) error {
	root, err := modules.RepoRoot()
	if err != nil {
		return err
	}
	suffix := ""
	if runtime.GOOS == "windows" {
		suffix = ".exe"
	}
	for _, name := range names {
		b, ok := modules.Repo.Find(name)
		if !ok {
			return fmt.Errorf("testbin: %q is not a registered binary", name)
		}
		if b.RootTestStub && !real {
			return fmt.Errorf("testbin: %s is a RootTestStub binary and its stub is not built yet; use BuildReal", name)
		}
		out := filepath.Join(dir, name+suffix)
		if pre := os.Getenv(PrebuiltEnv); pre != "" {
			data, err := os.ReadFile(filepath.Join(pre, name+suffix))
			if err == nil {
				if err := os.WriteFile(out, data, 0o755); err != nil {
					return err
				}
				continue
			}
		}
		cmd := exec.CommandContext(ctx, "go", "build", "-o", out, b.Main)
		cmd.Dir = filepath.Join(root, filepath.FromSlash(b.Module))
		cmd.Env = append(os.Environ(), "GOWORK=off")
		if b.GoToolchain == modules.ToolchainRelease {
			if v := goVersion(ctx, cmd.Dir); v != "go"+modules.ReleaseGo {
				return fmt.Errorf("%w: %s needs go%s, this is %s", ErrNeedsReleaseGo, name, modules.ReleaseGo, v)
			}
		}
		if o, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("testbin: go build %s: %v\n%s", name, err, o)
		}
	}
	return nil
}

// Template is the absolute path of the binary's <name>.warren.yaml.
func Template(t testing.TB, name string) string {
	t.Helper()
	p, err := template(name)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func template(name string) (string, error) {
	root, err := modules.RepoRoot()
	if err != nil {
		return "", err
	}
	b, ok := modules.Repo.Find(name)
	if !ok {
		return "", fmt.Errorf("testbin: %q is not a registered binary", name)
	}
	if b.Template == "" {
		return "", errors.New("testbin: " + name + " has no template")
	}
	return filepath.Join(root, filepath.FromSlash(b.Module), filepath.FromSlash(b.Template)), nil
}

// Templates is every registered template, sorted. It fails the test if there
// is none.
func Templates(t testing.TB) []string {
	t.Helper()
	var out []string
	for _, b := range modules.Repo.Binaries {
		if b.Template != "" {
			out = append(out, Template(t, b.Name))
		}
	}
	sort.Strings(out)
	if len(out) == 0 {
		t.Fatal("testbin: no templates are registered")
	}
	return out
}

// goVersion is the Go that builds in dir.
func goVersion(ctx context.Context, dir string) string {
	cmd := exec.CommandContext(ctx, "go", "env", "GOVERSION")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off")
	out, _ := cmd.Output()
	return strings.TrimSpace(string(out))
}
