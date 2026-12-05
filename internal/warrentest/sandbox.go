package warrentest

import (
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// The environment of the sandbox.
const (
	// envSandbox is WARREN_TEST_SANDBOX: "require" makes a missing scope
	// fatal, "fallback" never tries for one, "off" does neither the scope nor
	// the fallback. Unset, a scope is used where there is one and the
	// fallback where there is not.
	envSandbox = "WARREN_TEST_SANDBOX"
	// envLimits is WARREN_TEST_LIMITS, for example "memory=64M,tasks=200". It
	// overrides the limits the package asked for.
	envLimits = "WARREN_TEST_LIMITS"
	// envScopeOwner is the pid of the process that started the scope. Only it
	// sweeps the scope; a test binary started inside the scope inherits the
	// variable and must not.
	envScopeOwner = "WARREN_TEST_SCOPE_OWNER"
	// envTasks is the user's thread count the root measured once, for the
	// helpers' fallback limit, so no helper scans /proc at its start.
	envTasks = "WARREN_TEST_TASKS"
	// envSlack is WARREN_TEST_SLACK, how long past -test.timeout the scope
	// may live (a Go duration; default one minute). For the harness's tests.
	envSlack = "WARREN_TEST_SLACK"
	// envProbe caches the answer of the systemd probe ("ok" or "no").
	envProbe = "WARREN_TEST_SCOPE_PROBE"
)

// exitSandbox is the exit code of a test binary whose sandbox settings are
// wrong or whose required scope is missing.
const exitSandbox = 8

// Limits is what a test binary and its children may use. Memory is a byte
// count for the whole scope, Tasks a count of threads and processes.
type Limits struct {
	Memory int64
	Tasks  int
}

// The defaults: 2 GiB and 4096 tasks. TasksMax counts threads, and each Go
// child brings 5 to 15 of them.
const (
	defaultMemory = 2 << 30
	defaultTasks  = 4096
)

// WithLimits sets the limits of the scope for this package. WARREN_TEST_LIMITS
// still overrides them, and the memory is never more than the slice's cap.
func WithLimits(l Limits) MainOption {
	return func(c *mainConfig) { c.limits = &l }
}

// sandboxMode reads WARREN_TEST_SANDBOX. "" is automatic.
func sandboxMode() (string, error) {
	switch v := os.Getenv(envSandbox); v {
	case "", "require", "fallback", "off":
		return v, nil
	default:
		return "", fmt.Errorf("%s=%q is not require, fallback or off", envSandbox, v)
	}
}

// limitsFor is the limits to ask for: the option or the defaults, then
// WARREN_TEST_LIMITS over either.
func limitsFor(cfg *mainConfig) (Limits, error) {
	l := Limits{Memory: defaultMemory, Tasks: defaultTasks}
	if cfg.limits != nil {
		if cfg.limits.Memory > 0 {
			l.Memory = cfg.limits.Memory
		}
		if cfg.limits.Tasks > 0 {
			l.Tasks = cfg.limits.Tasks
		}
	}
	return parseLimits(os.Getenv(envLimits), l)
}

// parseLimits applies a "memory=64M,tasks=200" list over base.
func parseLimits(s string, base Limits) (Limits, error) {
	if s == "" {
		return base, nil
	}
	for _, kv := range strings.Split(s, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(kv), "=")
		if !ok {
			return base, fmt.Errorf("%s: %q is not name=value", envLimits, kv)
		}
		switch k {
		case "memory":
			n, err := parseSize(v)
			if err != nil {
				return base, fmt.Errorf("%s: memory: %v", envLimits, err)
			}
			base.Memory = n
		case "tasks":
			n, err := strconv.Atoi(v)
			if err != nil || n <= 0 {
				return base, fmt.Errorf("%s: tasks=%q is not a positive number", envLimits, v)
			}
			base.Tasks = n
		default:
			return base, fmt.Errorf("%s: unknown limit %q", envLimits, k)
		}
	}
	return base, nil
}

// parseSize reads a byte count with an optional K, M or G suffix (powers of
// 1024).
func parseSize(s string) (int64, error) {
	mult := int64(1)
	if n := len(s); n > 0 {
		switch s[n-1] {
		case 'K', 'k':
			mult, s = 1<<10, s[:n-1]
		case 'M', 'm':
			mult, s = 1<<20, s[:n-1]
		case 'G', 'g':
			mult, s = 1<<30, s[:n-1]
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%q is not a positive size", s)
	}
	return n * mult, nil
}

// formatSize is a byte count as a short size, "64M" when it divides evenly.
func formatSize(n int64) string {
	switch {
	case n >= 1<<30 && n%(1<<30) == 0:
		return strconv.FormatInt(n>>30, 10) + "G"
	case n >= 1<<20 && n%(1<<20) == 0:
		return strconv.FormatInt(n>>20, 10) + "M"
	default:
		return strconv.FormatInt(n, 10)
	}
}

// scopeRuntime is how long the scope may live: the test timeout and a slack.
// The sweep runs when m.Run returns, which a test that times out never does
// (it panics), so setsid orphans would keep the scope alive; systemd ends the
// scope at this time instead. It is 0 when there is no test timeout, and then
// nothing backstops orphans if the root dies abnormally (a kill, a fatal): the
// harness has no watcher for the root's death.
func scopeRuntime() time.Duration {
	f := flag.Lookup("test.timeout")
	if f == nil {
		return 0
	}
	g, ok := f.Value.(flag.Getter)
	if !ok {
		return 0
	}
	d, ok := g.Get().(time.Duration)
	if !ok || d <= 0 {
		return 0
	}
	slack := time.Minute
	if v, err := time.ParseDuration(os.Getenv(envSlack)); err == nil && v > 0 {
		slack = v
	}
	return d + slack
}

// wantsScope reports whether this test binary starts children: it registered
// a helper or passed Dispatch. The rest of the packages are not re-exec'd.
func wantsScope(cfg *mainConfig) bool {
	helpersMu.Lock()
	n := len(helpers)
	helpersMu.Unlock()
	return startsChildren(n, cfg)
}

func startsChildren(helperCount int, cfg *mainConfig) bool {
	return helperCount > 0 || len(cfg.dispatch) > 0
}

// scopeStep moves the root into a resource-capped scope when the package
// starts children and a scope is available. On success it does not return:
// it re-execs this binary inside the scope. It returns done with an exit code
// only when the sandbox is required and missing, or misconfigured.
func scopeStep(cfg *mainConfig) (code int, done bool) {
	mode, err := sandboxMode()
	if err != nil {
		fmt.Fprintln(os.Stderr, "warrentest:", err)
		return exitSandbox, true
	}
	if mode == "off" || os.Getenv(envScopeOwner) != "" || !wantsScope(cfg) {
		return 0, false
	}
	if mode == "fallback" {
		recordTasks()
		return 0, false
	}
	lim, err := limitsFor(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "warrentest:", err)
		return exitSandbox, true
	}
	// enterScope returns only when it failed: on success this process was
	// replaced.
	err = enterScope(lim)
	if mode == "require" {
		fmt.Fprintf(os.Stderr, "warrentest: %s=require and no scope: %v\n", envSandbox, err)
		return exitSandbox, true
	}
	recordTasks()
	return 0, false
}

// helperSandbox is what a helper child does for itself: it is the first to be
// killed when memory runs out, and with no scope around it, its thread count
// is bounded.
//
// measure says a child with no count from its root may measure the machine
// itself; a product's child (Dispatch) that did not get the root's marks
// takes no limit instead, which keeps its start fast.
func helperSandbox(measure bool) {
	setOOMScoreAdj(1000)
	if mode, err := sandboxMode(); err == nil && mode != "off" && os.Getenv(envScopeOwner) == "" {
		limitProcesses(measure)
	}
}
