package warrentest

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

const (
	// BinEnv names the directory of prebuilt Warren binaries.
	BinEnv = "WARREN_TEST_BIN"
	// RequireEnv, set to 1, turns the skip of an unset BinEnv into a failure.
	RequireEnv = "WARREN_TEST_REQUIRE"
	// DevbinsCommand builds that directory, run from a Warren checkout. The
	// Go is the one Warren's release is built with, which one plugin needs.
	DevbinsCommand = "GOTOOLCHAIN=go1.26.11 go run ./scripts/devbins -o "
)

// tester is the part of testing.TB the package uses, so its tests can fake it.
type tester interface {
	Helper()
	Skipf(format string, args ...any)
	Fatalf(format string, args ...any)
	Logf(format string, args ...any)
	Cleanup(func())
	Failed() bool
}

// Bins returns the directory of Warren binaries named by WARREN_TEST_BIN,
// after checking that it holds a warren that runs "version". When the variable
// is unset the test skips with the command that produces the directory, or
// fails when WARREN_TEST_REQUIRE=1.
func Bins(t testing.TB) string {
	t.Helper()
	return bins(t, os.Getenv)
}

func bins(t tester, getenv func(string) string) string {
	t.Helper()
	dir := getenv(BinEnv)
	if dir == "" {
		msg := fmt.Sprintf("no Warren binaries: in a Warren checkout run `%s/path/to/bin`, then set %s=/path/to/bin", DevbinsCommand, BinEnv)
		if getenv(RequireEnv) == "1" {
			t.Fatalf("%s (%s=1 makes this a failure)", msg, RequireEnv)
			return ""
		}
		t.Skipf("%s (%s=1 makes this a failure)", msg, RequireEnv)
		return ""
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		t.Fatalf("%s=%q: %v", BinEnv, dir, err)
		return ""
	}
	exe := filepath.Join(abs, "warren")
	if runtime.GOOS == "windows" {
		exe += ".exe"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if out, err := exec.CommandContext(ctx, exe, "version").CombinedOutput(); err != nil {
		t.Fatalf("%s=%q: `warren version` failed (build the directory with `%s%s`): %v\n%s", BinEnv, dir, DevbinsCommand, dir, err, out)
		return ""
	}
	return abs
}
