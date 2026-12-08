package modules

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// GoVersion is the Go that builds in dir, as `go env GOVERSION` says, with
// extraEnv added to the environment. It is "" when go cannot be run.
func GoVersion(ctx context.Context, dir string, extraEnv ...string) string {
	cmd := exec.CommandContext(ctx, "go", "env", "GOVERSION")
	cmd.Dir = dir
	cmd.Env = append(append(os.Environ(), "GOWORK=off"), extraEnv...)
	out, _ := cmd.Output()
	return strings.TrimSpace(string(out))
}

// Build builds package pkg of binary b's module (b.Main when pkg is "") into
// dest, with the workspace off. root is the repository root and extraEnv is
// added to the environment of go build. It is the one build step devbins and
// the test binaries (internal/testbin) share.
func Build(ctx context.Context, root string, b Binary, pkg, dest string, extraEnv ...string) error {
	if pkg == "" {
		pkg = b.Main
	}
	cmd := exec.CommandContext(ctx, "go", "build", "-o", dest, pkg)
	cmd.Dir = filepath.Join(root, filepath.FromSlash(b.Module))
	cmd.Env = append(append(os.Environ(), "GOWORK=off"), extraEnv...)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("go build %s: %v\n%s", b.Name, err, out)
	}
	return nil
}
