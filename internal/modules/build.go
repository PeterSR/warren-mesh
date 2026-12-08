package modules

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// BuildOptions are the choices of one `go build` of a registry binary. Every
// build of the repository's binaries (devbins, the test binaries, the module
// tool's build command) takes its arguments and environment from BuildArgs and
// BuildEnv, so they cannot drift apart: the workspace is off and cgo is off,
// as in the release builds.
type BuildOptions struct {
	Trimpath bool
	BuildVCS string // -buildvcs=<value> when not empty
	Ldflags  string
	GOOS     string // the target, when not empty
	GOARCH   string
	ExtraEnv []string
}

// BuildArgs is the argument list of `go build` for package pkg into dest.
func BuildArgs(o BuildOptions, pkg, dest string) []string {
	a := []string{"build"}
	if o.Trimpath {
		a = append(a, "-trimpath")
	}
	if o.BuildVCS != "" {
		a = append(a, "-buildvcs="+o.BuildVCS)
	}
	if o.Ldflags != "" {
		a = append(a, "-ldflags", o.Ldflags)
	}
	return append(a, "-o", dest, pkg)
}

// BuildEnv is the environment `go build` gets, added to the process's own. The
// goreleaser configuration that scripts/modules gen writes renders its env
// lines from it.
func BuildEnv(o BuildOptions) []string {
	env := []string{"CGO_ENABLED=0", "GOWORK=off"}
	if o.GOOS != "" {
		env = append(env, "GOOS="+o.GOOS)
	}
	if o.GOARCH != "" {
		env = append(env, "GOARCH="+o.GOARCH)
	}
	return append(env, o.ExtraEnv...)
}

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
// dest, from the module under root, with BuildArgs and BuildEnv; extraEnv is
// added to the environment.
func Build(ctx context.Context, root string, b Binary, pkg, dest string, extraEnv ...string) error {
	if pkg == "" {
		pkg = b.Main
	}
	cmd := exec.CommandContext(ctx, "go", BuildArgs(BuildOptions{}, pkg, dest)...)
	cmd.Dir = filepath.Join(root, filepath.FromSlash(b.Module))
	cmd.Env = append(os.Environ(), BuildEnv(BuildOptions{ExtraEnv: extraEnv})...)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("go build %s: %v\n%s", b.Name, err, out)
	}
	return nil
}
