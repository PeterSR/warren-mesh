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
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/modules"
)

// PrebuiltEnv names a directory that holds binaries built beforehand, for
// running a compiled test on a host without Go. A binary found there is
// copied instead of built.
const PrebuiltEnv = "WARREN_E2E_PREBUILT"

// Build builds the named registry binaries into dir, as dir/<name>
// (<name>.exe on Windows), and fails the test if it cannot.
func Build(t testing.TB, ctx context.Context, dir string, names ...string) {
	t.Helper()
	if err := BuildTo(ctx, dir, names...); err != nil {
		t.Fatal(err)
	}
}

// BuildTo is Build for code without a test, such as TestMain.
func BuildTo(ctx context.Context, dir string, names ...string) error {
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
