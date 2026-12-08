// Command devbins builds warren and every released plugin of the module
// registry (internal/modules) for this host into one directory. A program
// outside this repository that needs a Warren to run against (its end to end
// test, through sdk/go/warrentest) takes that directory in WARREN_TEST_BIN
// instead of building Warren itself. Run it from the repository root with the
// release Go (modules.ReleaseGo), since one plugin is built on it only:
//
//	GOTOOLCHAIN=go1.26.11 go run ./scripts/devbins -o /path/to/bin
//
// A binary added to the registry as Released is built without a change here.
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/modules"
)

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "devbins:", err)
		os.Exit(1)
	}
}

func run(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("devbins", flag.ContinueOnError)
	out := fs.String("o", "", "directory to build the binaries into (created if missing)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *out == "" || fs.NArg() != 0 {
		return fmt.Errorf("usage: devbins -o <dir>")
	}
	dir, err := filepath.Abs(*out)
	if err != nil {
		return err
	}
	root, err := modules.RepoRoot()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	return build(modules.Repo, root, dir, stdout)
}

// build builds the released binaries of reg, whose module directories are
// under root, into dir.
func build(reg modules.Registry, root, dir string, stdout io.Writer) error {
	suffix := ""
	if runtime.GOOS == "windows" {
		suffix = ".exe"
	}
	for _, b := range reg.Released() {
		modDir := filepath.Join(root, filepath.FromSlash(b.Module))
		if b.GoToolchain == modules.ToolchainRelease {
			if v := goVersion(modDir); v != "go"+modules.ReleaseGo {
				return fmt.Errorf("%s is built on go%s only, this is %s (set GOTOOLCHAIN=go%s)", b.Name, modules.ReleaseGo, v, modules.ReleaseGo)
			}
		}
		dest := filepath.Join(dir, b.Name+suffix)
		cmd := exec.Command("go", "build", "-o", dest, b.Main)
		cmd.Dir = modDir
		cmd.Env = append(os.Environ(), "GOWORK=off")
		if o, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("go build %s: %v\n%s", b.Name, err, o)
		}
		fmt.Fprintln(stdout, dest)
	}
	return nil
}

func goVersion(dir string) string {
	cmd := exec.Command("go", "env", "GOVERSION")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off")
	out, _ := cmd.Output()
	return strings.TrimSpace(string(out))
}
