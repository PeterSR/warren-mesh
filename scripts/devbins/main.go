// Command devbins builds warren and every released plugin of the module
// registry (internal/modules) for this host into one directory, the set a
// program outside this repository tests against through sdk/go/meshtest
// (WARREN_TEST_BIN names the directory). Run it from the repository root:
//
//	go run ./scripts/devbins -o /path/to/bin
//
// The binaries are built with the Go Warren releases with (modules.ReleaseGo):
// devbins sets GOTOOLCHAIN for its builds, and refuses before building
// anything if a binary that needs that Go would not get it. They are built with
// cgo off, as the release builds are, and each built binary's build information
// is checked afterwards: its Go must be the release Go, and its vcs revision,
// when the build recorded one, the checkout's. A git worktree's build records
// none, because Go stamps no vcs information when .git is a file, so the check
// does nothing there (the stamp still records the commit). The directory is
// built beside the target and renamed into place, so a failed run leaves no
// partial set (an interrupted run can leave its hidden work directory, and the
// next run removes those that are an hour old). devbins.json in it lists what
// was built and from which commit, which meshtest.Bins checks, and a later run
// replaces the directory only if it holds exactly the files that list names. A
// binary added to the registry as Released is built without a change here.
package main

import (
	"context"
	"debug/buildinfo"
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
	"time"

	"github.com/warren-mesh/warren-mesh/internal/modules"
)

// stampFile is the file in the output directory that lists its binaries.
// sdk/go/meshtest reads it under the same name (a test of this package keeps
// the two together).
const stampFile = "devbins.json"

// stamp is the content of stampFile.
type stamp struct {
	Version  string   `json:"version"` // what `warren version` printed
	Go       string   `json:"go"`      // what the binaries were built with
	Commit   string   `json:"commit"`  // of the checkout, "" when it is not a git checkout
	Dirty    bool     `json:"dirty"`   // the checkout had uncommitted changes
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
	// buildInfo is the Go and the vcs revision a built binary records.
	buildInfo func(path string) (goVersion, revision string, err error)
	// commit is the checkout's HEAD and whether it has uncommitted changes.
	commit func() (rev string, dirty bool)
	// rename moves a directory; the swap of the output into place uses it.
	rename func(from, to string) error
	// env is what every child go command is given on top of the environment.
	env []string
}

// toolchain is the GOTOOLCHAIN of every child go command.
var toolchain = "GOTOOLCHAIN=go" + modules.ReleaseGo

func newTool(reg modules.Registry, root string, stdout io.Writer) *tool {
	tl := &tool{reg: reg, root: root, stdout: stdout, goos: runtime.GOOS, goarch: runtime.GOARCH, env: []string{toolchain}, rename: os.Rename}
	tl.goVersion = func(dir string) string { return modules.GoVersion(context.Background(), dir, tl.env...) }
	tl.build = func(b modules.Binary, dest string) error {
		return modules.Build(context.Background(), root, b, "", dest, tl.env...)
	}
	tl.version = func(warren string) string {
		// A scratch environment: the command reads and writes nothing of the host's.
		dir, err := os.MkdirTemp("", "devbins-version")
		if err != nil {
			return ""
		}
		defer os.RemoveAll(dir)
		cmd := exec.Command(warren, "version")
		cmd.Env = []string{"HOME=" + dir, "XDG_CONFIG_HOME=" + dir, "WARREN_STATE_DIR=" + dir, "WARREN_RUNTIME_DIR=" + dir, "WARREN_LIB_DIR=" + dir, "TMPDIR=" + dir}
		out, _ := cmd.Output()
		return strings.TrimSpace(string(out))
	}
	tl.buildInfo = func(path string) (string, string, error) {
		bi, err := buildinfo.ReadFile(path)
		if err != nil {
			return "", "", err
		}
		rev := ""
		for _, s := range bi.Settings {
			if s.Key == "vcs.revision" {
				rev = s.Value
			}
		}
		return bi.GoVersion, rev, nil
	}
	tl.commit = func() (string, bool) {
		out, err := exec.Command("git", "-C", root, "rev-parse", "HEAD").Output()
		if err != nil {
			return "", false
		}
		st, _ := exec.Command("git", "-C", root, "status", "--porcelain").Output()
		return strings.TrimSpace(string(out)), len(strings.TrimSpace(string(st))) > 0
	}
	return tl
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
	removeStaleWorkDirs(dir)
	// The work directory is made fresh beside the target, with a name nobody
	// else has, so nothing that is already there is touched.
	tmp, err := os.MkdirTemp(filepath.Dir(dir), "."+filepath.Base(dir)+".devbins-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	if err := os.Chmod(tmp, 0o755); err != nil {
		return err
	}
	rev, dirty := tl.commit()
	st := stamp{Go: "go" + modules.ReleaseGo, Commit: rev, Dirty: dirty}
	for _, b := range bins {
		dest := filepath.Join(tmp, b.Name+suffix)
		if err := tl.build(b, dest); err != nil {
			return err
		}
		// What was built is what was asked for: the release Go, and the checkout's commit.
		goVer, vcs, err := tl.buildInfo(dest)
		if err != nil {
			return fmt.Errorf("%s: cannot read the build information: %v", b.Name, err)
		}
		if goVer != "go"+modules.ReleaseGo {
			return fmt.Errorf("%s was built with %s, not go%s", b.Name, goVer, modules.ReleaseGo)
		}
		if vcs != "" && rev != "" && vcs != rev {
			return fmt.Errorf("%s records revision %s, and the checkout is at %s", b.Name, vcs, rev)
		}
		st.Binaries = append(st.Binaries, b.Name+suffix)
	}
	st.Version = tl.version(filepath.Join(tmp, "warren"+suffix))
	raw, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(tmp, stampFile), append(raw, '\n'), 0o644); err != nil {
		return err
	}
	if err := swap(tl.rename, tmp, dir, replace); err != nil {
		return err
	}
	for _, n := range st.Binaries {
		fmt.Fprintln(tl.stdout, filepath.Join(dir, n))
	}
	return nil
}

// swap renames the new directory into place. An old output is renamed aside
// first and removed once the new one is in, so there is no moment without one,
// and it is put back if the new one cannot be renamed in.
func swap(rename func(from, to string) error, tmp, dir string, replace bool) error {
	if !replace {
		return rename(tmp, dir)
	}
	aside, err := os.MkdirTemp(filepath.Dir(dir), "."+filepath.Base(dir)+".old-")
	if err != nil {
		return err
	}
	old := filepath.Join(aside, "old")
	if err := rename(dir, old); err != nil {
		os.RemoveAll(aside)
		return err
	}
	if err := rename(tmp, dir); err != nil {
		_ = rename(old, dir) // best effort: put the old output back
		os.RemoveAll(aside)
		return err
	}
	return os.RemoveAll(aside)
}

// checkTarget says whether dir exists and is to be replaced. It refuses a
// directory that is not exactly an earlier devbins output: empty, or holding
// the files its devbins.json lists and that file, and nothing else, so a file a
// user dropped there is never deleted with it.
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
	foreign := fmt.Errorf("%s is not empty and is not exactly the output of an earlier devbins run (its %s must list every file in it); name a new directory", dir, stampFile)
	raw, err := os.ReadFile(filepath.Join(dir, stampFile))
	if err != nil {
		return false, foreign
	}
	var st stamp
	if json.Unmarshal(raw, &st) != nil {
		return false, foreign
	}
	want := append([]string{stampFile}, st.Binaries...)
	for _, e := range entries {
		if !slices.Contains(want, e.Name()) || e.IsDir() {
			return false, foreign
		}
	}
	return true, nil
}

// removeStaleWorkDirs removes the hidden work directories of this tool that an
// interrupted run left beside the target, once they are an hour old (a run that
// is still going has a young one).
func removeStaleWorkDirs(dir string) {
	parent, base := filepath.Dir(dir), filepath.Base(dir)
	entries, err := os.ReadDir(parent)
	if err != nil {
		return
	}
	for _, e := range entries {
		n := e.Name()
		if !e.IsDir() || !(strings.HasPrefix(n, "."+base+".devbins-") || strings.HasPrefix(n, "."+base+".old-")) {
			continue
		}
		if fi, err := e.Info(); err == nil && time.Since(fi.ModTime()) > time.Hour {
			os.RemoveAll(filepath.Join(parent, n))
		}
	}
}
