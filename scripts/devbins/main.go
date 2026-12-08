// Command devbins builds warren and every released plugin of the module
// registry (internal/modules) for this host into one directory, the set a
// program outside this repository tests against through sdk/go/meshtest
// (WARREN_TEST_BIN names the directory). Run it from the repository root:
//
//	go run ./scripts/devbins -o /path/to/bin
//
// The binaries are built with the Go Warren releases with
// (modules.ReleaseGo): devbins sets GOTOOLCHAIN for its builds, and refuses
// before building anything if a binary that needs that Go would not get it.
// The directory is built beside the target and renamed into place, so a
// failed run leaves no partial set; devbins.json in it lists what was built,
// which meshtest.Bins checks. A binary added to the registry as Released is
// built without a change here.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/modules"
)

// stampFile is the file in the output directory that lists its binaries.
// sdk/go/meshtest reads it under the same name (a test of this package keeps
// the two together).
const stampFile = "devbins.json"

// stamp is the content of stampFile.
type stamp struct {
	Version  string   `json:"version"` // what `warren version` printed
	Go       string   `json:"go"`
	Binaries []string `json:"binaries"`
}

func main() {
	root, err := modules.RepoRoot()
	if err != nil {
		fmt.Fprintln(os.Stderr, "devbins:", err)
		os.Exit(1)
	}
	tl := newTool(modules.Repo, root, os.Stdout)
	if err := tl.run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "devbins:", err)
		os.Exit(1)
	}
}

// tool is devbins with its outside world, which the tests replace.
type tool struct {
	reg          modules.Registry
	root         string
	stdout       io.Writer
	goos, goarch string
	// goVersion is the Go a build in dir gets, with the toolchain set.
	goVersion func(dir string) string
	// build builds binary b into dest.
	build func(b modules.Binary, dest string) error
	// version is what the built warren says its version is.
	version func(warren string) string
}

// toolchain is the GOTOOLCHAIN of every child go command.
var toolchain = "GOTOOLCHAIN=go" + modules.ReleaseGo

func newTool(reg modules.Registry, root string, stdout io.Writer) *tool {
	return &tool{
		reg: reg, root: root, stdout: stdout, goos: runtime.GOOS, goarch: runtime.GOARCH,
		goVersion: func(dir string) string { return modules.GoVersion(context.Background(), dir, toolchain) },
		build: func(b modules.Binary, dest string) error {
			return modules.Build(context.Background(), root, b, "", dest, toolchain)
		},
		version: func(warren string) string {
			out, _ := exec.Command(warren, "version").Output()
			return strings.TrimSpace(string(out))
		},
	}
}

func (tl *tool) run(args []string) error {
	fs := flag.NewFlagSet("devbins", flag.ContinueOnError)
	out := fs.String("o", "", "directory to build the binaries into (replaced if it is a devbins directory or empty)")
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
	suffix := ""
	if tl.goos == "windows" {
		suffix = ".exe"
	}
	// Everything that can be refused is refused before the first build.
	var bins []modules.Binary
	for _, b := range tl.reg.Released() {
		if len(b.Platforms) > 0 && !slices.Contains(b.Platforms, tl.goos+"/"+tl.goarch) {
			continue
		}
		if b.GoToolchain == modules.ToolchainRelease {
			dirOf := filepath.Join(tl.root, filepath.FromSlash(b.Module))
			if v := tl.goVersion(dirOf); v != "go"+modules.ReleaseGo {
				return fmt.Errorf("%s is built on go%s only, and the go command here gives %q", b.Name, modules.ReleaseGo, v)
			}
		}
		bins = append(bins, b)
	}
	replace, err := checkTarget(dir)
	if err != nil {
		return err
	}
	tmp := dir + ".tmp"
	if err := os.RemoveAll(tmp); err != nil {
		return err
	}
	if err := os.Mkdir(tmp, 0o755); err != nil {
		return err
	}
	st := stamp{Go: "go" + modules.ReleaseGo}
	for _, b := range bins {
		if err := tl.build(b, filepath.Join(tmp, b.Name+suffix)); err != nil {
			os.RemoveAll(tmp)
			return err
		}
		st.Binaries = append(st.Binaries, b.Name+suffix)
	}
	st.Version = tl.version(filepath.Join(tmp, "warren"+suffix))
	raw, err := json.MarshalIndent(st, "", "  ")
	if err == nil {
		err = os.WriteFile(filepath.Join(tmp, stampFile), append(raw, '\n'), 0o644)
	}
	if err == nil && replace {
		err = os.RemoveAll(dir)
	}
	if err == nil {
		err = os.Rename(tmp, dir)
	}
	if err != nil {
		os.RemoveAll(tmp)
		return err
	}
	for _, n := range st.Binaries {
		fmt.Fprintln(tl.stdout, filepath.Join(dir, n))
	}
	return nil
}

// checkTarget says whether dir exists and is to be replaced. It refuses a
// directory that holds something other than an earlier devbins output.
func checkTarget(dir string) (replace bool, err error) {
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if len(entries) == 0 {
		return true, nil
	}
	if _, err := os.Stat(filepath.Join(dir, stampFile)); err != nil {
		return false, fmt.Errorf("%s is not empty and is not the output of an earlier devbins run (no %s); name a new directory", dir, stampFile)
	}
	return true, nil
}
