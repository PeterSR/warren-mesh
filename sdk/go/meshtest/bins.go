package meshtest

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

const (
	// BinEnv names the directory of prebuilt Warren binaries, as an absolute
	// path.
	BinEnv = "WARREN_TEST_BIN"
	// RequireEnv, set to exactly 1, turns the skip of an unset BinEnv into a
	// failure.
	RequireEnv = "WARREN_TEST_REQUIRE"
	// StampFile is the file of the directory that lists its binaries; devbins
	// writes it, last, when it has built them all.
	StampFile = "devbins.json"
)

// devbins is the command that makes the directory, without the Go: devbins
// sets the toolchain itself.
const devbins = "go run ./scripts/devbins -o /absolute/path/to/bin"

// stamp is the content of StampFile.
type stamp struct {
	Version  string   `json:"version"`
	Go       string   `json:"go"`
	Commit   string   `json:"commit"`
	Dirty    bool     `json:"dirty"`
	Binaries []string `json:"binaries"`
}

// tester is the part of testing.TB that Bins uses, so its tests can fake it.
type tester interface {
	Helper()
	Skipf(format string, args ...any)
	Fatalf(format string, args ...any)
	Logf(format string, args ...any)
	TempDir() string
}

// Bins returns the absolute directory of Warren binaries named by
// WARREN_TEST_BIN, after checking that it is a complete devbins output and
// that its warren runs "version". When the variable is unset the test skips
// with the command that produces the directory, or fails when
// WARREN_TEST_REQUIRE=1. A directory that is set but not usable always fails.
func Bins(t testing.TB) string {
	t.Helper()
	return bins(t, os.Getenv)
}

func bins(t tester, getenv func(string) string) string {
	t.Helper()
	dir := getenv(BinEnv)
	if dir == "" {
		msg := fmt.Sprintf("no Warren binaries: in a Warren checkout run `%s`, then set %s to that directory", devbins, BinEnv)
		if getenv(RequireEnv) == "1" {
			t.Fatalf("%s (and %s=1 is set)", msg, RequireEnv)
			return ""
		}
		t.Skipf("%s (set %s=1 to make this a failure)", msg, RequireEnv)
		return ""
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		t.Fatalf("%s=%q: %v", BinEnv, dir, err)
		return ""
	}
	raw, err := os.ReadFile(filepath.Join(abs, StampFile))
	if err != nil {
		t.Fatalf("%s=%q is not a devbins directory (%v); build it with `%s`", BinEnv, dir, err, devbins)
		return ""
	}
	var st stamp
	if err := json.Unmarshal(raw, &st); err != nil || len(st.Binaries) == 0 {
		t.Fatalf("%s=%q: %s is unreadable (%v); build the directory again with `%s`", BinEnv, dir, StampFile, err, devbins)
		return ""
	}
	exe := "warren"
	if runtime.GOOS == "windows" {
		exe += ".exe"
	}
	hasWarren := false
	for _, n := range st.Binaries {
		fi, err := os.Stat(filepath.Join(abs, n))
		if err != nil || !fi.Mode().IsRegular() {
			t.Fatalf("%s=%q lists %s and it is missing: build the directory again with `%s`", BinEnv, dir, n, devbins)
			return ""
		}
		hasWarren = hasWarren || n == exe
	}
	if !hasWarren {
		t.Fatalf("%s=%q lists no warren: build the directory again with `%s`", BinEnv, dir, devbins)
		return ""
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, filepath.Join(abs, exe), "version")
	cmd.Env = scratchEnv(t.TempDir(), abs)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%s=%q: `warren version` failed: %v\n%s", BinEnv, dir, err, out)
		return ""
	}
	commit := st.Commit
	if commit != "" && st.Dirty {
		commit += " (modified)"
	}
	t.Logf("meshtest: Warren %s (%s, commit %s) from %s", st.Version, st.Go, commit, abs)
	return abs
}

// scratchEnv is the environment of a command that needs no state of the host:
// every directory Warren would use is under dir, and PATH is led by bin.
func scratchEnv(dir, bin string) []string {
	return []string{"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
		"HOME=" + filepath.Join(dir, "home"), "XDG_CONFIG_HOME=" + filepath.Join(dir, "home", "c"),
		"WARREN_STATE_DIR=" + filepath.Join(dir, "s"), "WARREN_RUNTIME_DIR=" + filepath.Join(dir, "r"),
		"WARREN_LIB_DIR=" + filepath.Join(dir, "l"), "TMPDIR=" + dir}
}
