package warrentest

import (
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// The environment a test binary and its children share.
const (
	// envHelper names the helper a child was started as.
	envHelper = "WARREN_TEST_HELPER"
	// envDepth counts the generations between the root test binary and this
	// process.
	envDepth = "WARREN_TEST_DEPTH"
	// envRoot is "<pid>:<exe>" of the root test binary. Every descendant
	// inherits it unless its environment was rebuilt.
	envRoot = "WARREN_TEST_ROOT"
)

// The exit codes of a child that was refused.
const (
	exitUnknownHelper = 3
	exitTooDeep       = 4
	exitNoMode        = 5
	exitNoDepth       = 6
	exitLocked        = 7
)

// maxDepth is how many generations of helpers a test binary may start.
const maxDepth = 4

// MainOption configures Main.
type MainOption func(*mainConfig)

type mainConfig struct {
	dispatch []func() (bool, int)
	limits   *Limits
}

var (
	helpersMu sync.Mutex
	helpers   = map[string]func() int{}
)

// Dispatch runs f before anything else, the loop guard included. f reports
// whether this process was started as a child mode it knows (the product
// re-execs its own binary with an argv command, as process.RunHelper does)
// and, if so, the exit code. Main exits with that code. f must decide from
// argv alone, never from an inherited environment variable: the variable
// outlives the process it was meant for and is passed on to its children.
func Dispatch(f func() (ran bool, code int)) MainOption {
	return func(c *mainConfig) { c.dispatch = append(c.dispatch, f) }
}

// RegisterHelper registers a test child mode: started through Command or
// Self, the binary runs f instead of the tests and exits with its result.
// Call it from an init function, in the file that defines the helper, so a
// helper that exists on one platform only is registered there only.
func RegisterHelper(name string, f func() int) {
	helpersMu.Lock()
	defer helpersMu.Unlock()
	if _, dup := helpers[name]; dup {
		panic("warrentest: helper " + strconv.Quote(name) + " registered twice")
	}
	helpers[name] = f
}

// Main is TestMain for every test package. It runs the product's own child
// modes (Dispatch) and the test's (RegisterHelper) when the binary was
// started as one, refuses to run the tests in a child that lost its mode,
// and otherwise runs the tests. Main parses the command line, so a package
// defines its own test flags at init, before Main runs.
//
//	func TestMain(m *testing.M) {
//		warrentest.Main(m, warrentest.Dispatch(runHelper))
//	}
func Main(m *testing.M, opts ...MainOption) {
	mainRan.Store(true)
	var cfg mainConfig
	for _, o := range opts {
		o(&cfg)
	}
	if code, done := enter(&cfg); done {
		os.Exit(code)
	}
	cleanup := func() {}
	if wantsScope(&cfg) {
		cleanup = exportDiskTemp()
	}
	code := m.Run()
	cleanup()
	os.Exit(finishScope(code))
}

// mainRan is set once Main has run: Self refuses to start children before,
// since a package without Main has no guard against them.
var mainRan atomic.Bool

// enter decides what this process is. It reports done with an exit code when
// the process was a child mode or was refused, and otherwise makes it the
// root and returns done false: the tests run.
func enter(cfg *mainConfig) (code int, done bool) {
	if len(cfg.dispatch) > 0 && len(os.Args) > 1 && !strings.HasPrefix(os.Args[1], "-") {
		// A command in argv, where a test binary gets flags only: a child
		// mode of the product. It cannot be told apart once f has run it.
		helperSandbox(false)
	}
	for _, f := range cfg.dispatch {
		if ran, code := f(); ran {
			return code, true
		}
	}
	if name := os.Getenv(envHelper); name != "" {
		helpersMu.Lock()
		f, known := helpers[name]
		helpersMu.Unlock()
		if !known {
			fmt.Fprintf(os.Stderr, "warrentest: unknown helper %q\n", name)
			return exitUnknownHelper, true
		}
		d, err := parseDepth(os.Getenv(envDepth))
		if err != nil {
			fmt.Fprintf(os.Stderr, "warrentest: helper %q: %v\n", name, err)
			return exitTooDeep, true
		}
		if d > maxDepth {
			fmt.Fprintf(os.Stderr, "warrentest: helper %q is %d generations deep, more than %d\n", name, d, maxDepth)
			return exitTooDeep, true
		}
		// Depth comes from the environment, so a helper started with the
		// name alone would read 0. A helper that a test binary started has
		// depth 1 or more, from Self; with none, it was not started by Self.
		if d == 0 && parentRunsExe(selfPath()) {
			fmt.Fprintf(os.Stderr, "warrentest: helper %q has no depth and its parent runs this executable; start it with warrentest.Self or Command\n", name)
			return exitNoDepth, true
		}
		// The mode is not inherited: a child the helper starts with
		// os.Environ() has no mode and is refused, instead of running this
		// helper again one generation on. HelperName keeps the name.
		_ = os.Unsetenv(envHelper)
		helperSandbox(true)
		return f(), true
	}
	if fuzzWorker() {
		// go test starts its own fuzz workers from the test binary, with no
		// mode of ours, and they run the fuzz targets.
		return 0, false
	}
	self := selfPath()
	if runaway(os.Getenv(envRoot), os.Getpid(), self) || parentRunsExe(self) {
		fmt.Fprintln(os.Stderr, "warrentest: a test child has no mode; start it with warrentest.Self or Command")
		return exitNoMode, true
	}
	// Neither the environment nor the parent can be trusted in a child whose
	// environment was rebuilt and whose parent is a shell or a service
	// manager. The root holds a lock on its executable for its life, so a
	// second process running the same file without a mode finds it taken.
	// The one cost: running the same test binary file twice at once by hand
	// makes the second refuse. go test builds each package's binary in a
	// directory of its own, so its runs are unaffected. The kernel drops the
	// lock when the root dies.
	if lockExe(self) {
		fmt.Fprintln(os.Stderr, "warrentest: a test child has no mode and the test binary is already running; start it with warrentest.Self or Command")
		return exitLocked, true
	}
	// The root, or a test binary of another package started from one.
	_ = os.Setenv(envRoot, strconv.Itoa(os.Getpid())+":"+self)
	// A package that starts children moves into a capped scope, by exec, so
	// the root keeps its pid and the marker above stays true.
	return scopeStep(cfg)
}

// runaway reports whether root, the inherited WARREN_TEST_ROOT, names the
// executable self under a pid other than this process's. The root itself,
// which keeps its pid when it re-execs, is not a runaway, and neither is a
// binary of another package.
func runaway(root string, pid int, self string) bool {
	rootPid, rootExe, ok := strings.Cut(root, ":")
	if !ok {
		return false
	}
	if n, err := strconv.Atoi(rootPid); err != nil || n == pid {
		return false
	}
	return sameExe(rootExe, self)
}

// sameExe reports whether the paths name the same file, by device and inode:
// a hardlink or a symlink to a binary is the same executable, a cp copy of it
// (a new inode) is not.
func sameExe(a, b string) bool {
	if a == b {
		return true
	}
	fa, err := os.Stat(a)
	if err != nil {
		return false
	}
	fb, err := os.Stat(b)
	return err == nil && os.SameFile(fa, fb)
}

// fuzzWorker reports whether this process is a child go test's fuzzing
// started, from the parsed test.fuzzworker flag.
func fuzzWorker() bool {
	if !flag.Parsed() {
		flag.Parse()
	}
	f := flag.Lookup("test.fuzzworker")
	return f != nil && f.Value.String() == "true"
}

// parseDepth reads a WARREN_TEST_DEPTH value: empty is 0, and anything that
// is not a non-negative number is an error.
func parseDepth(v string) (int, error) {
	if v == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%s=%q is not a non-negative number", envDepth, v)
	}
	return n, nil
}

func depth() int {
	n, _ := parseDepth(os.Getenv(envDepth))
	return n
}
