package conntest

import (
	"flag"
	"fmt"
	"io"
	"os"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testfd"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// settle is how long a leak check waits for descriptors and goroutines that
// are on their way out (a close that a goroutine is about to do). It is a
// bound on a hang, not a measure of anything.
const settle = 5 * time.Second

// allowedTop are the functions that may be the innermost frame of a
// goroutine the run leaves behind: the test runner's and the runtime's own.
var allowedTop = []string{
	"testing.",   // the framework's runners, alarms and cleanup
	"runtime.",   // finalizers, the scavenger, the poller
	"os/signal.", // signal.Notify's loop, which never ends
}

// allowedAnywhere are the functions that, on a goroutine's stack at any
// depth, make it not a leak.
var allowedAnywhere = []string{
	// A test's http.Client keeps idle connections, each with a read loop and
	// a write loop, until the transport is closed or they time out.
	"net/http.(*persistConn).readLoop",
	"net/http.(*persistConn).writeLoop",
}

// goroutine is one entry of runtime.Stack.
type goroutine struct {
	id     string
	frames []string // function names, innermost first
	text   string
}

// goroutines lists every goroutine now, parsed from runtime.Stack.
func goroutines() []goroutine {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	var out []goroutine
	for _, block := range strings.Split(strings.TrimSpace(string(buf)), "\n\n") {
		lines := strings.Split(block, "\n")
		var id string
		if _, err := fmt.Sscanf(lines[0], "goroutine %s", &id); err != nil {
			continue
		}
		g := goroutine{id: id, text: block}
		for _, l := range lines[1:] {
			if strings.HasPrefix(l, "created by ") {
				break
			}
			if l == "" || l[0] == '\t' {
				continue // a file:line
			}
			if i := strings.LastIndex(l, "("); i > 0 {
				l = l[:i]
			}
			g.frames = append(g.frames, l)
		}
		out = append(out, g)
	}
	return out
}

// leaked reports whether g is a goroutine nobody allowed.
func (g goroutine) leaked() bool {
	for _, f := range g.frames {
		for _, a := range allowedAnywhere {
			if strings.HasPrefix(f, a) {
				return false
			}
		}
	}
	if len(g.frames) == 0 {
		return false
	}
	for _, a := range allowedTop {
		if strings.HasPrefix(g.frames[0], a) {
			return false
		}
	}
	return true
}

// state is what a leak check compares against: the descriptors and the
// goroutines that existed before the run.
type state struct {
	fds        testfd.Set // nil where the system cannot list descriptors
	goroutines map[string]bool
}

func take() state {
	s := state{goroutines: map[string]bool{}}
	if runtime.GOOS == "linux" {
		s.fds, _ = testfd.Take()
	}
	for _, g := range goroutines() {
		s.goroutines[g.id] = true
	}
	return s
}

// leaks describes what exists now that did not in before, or "". hard says
// whether any of it is more than the runtime's own splice pipes, which the
// collector empties.
func (before state) leaks() (report string, hard bool) {
	var out []string
	if before.fds != nil {
		if now, err := testfd.Take(); err == nil {
			var added []string
			for fd, id := range now.Added(before.fds) {
				added = append(added, fmt.Sprintf("fd %d: %v", fd, id))
				if !strings.HasPrefix(id.Name, "pipe:") {
					hard = true
				}
			}
			sort.Strings(added)
			out = append(out, added...)
		}
	}
	for _, g := range goroutines() {
		if !before.goroutines[g.id] && g.leaked() {
			out = append(out, "goroutine still running:\n"+g.text)
			hard = true
		}
	}
	return strings.Join(out, "\n"), hard
}

// wait is leaks, retried until it is empty or the limit passes.
//
// It does not collect garbage while anything but splice pipes is left. A
// connection that its owner dropped without closing is unreachable, and its
// finalizer closes the socket at the next collection: a check that collected
// first would never see the leak it exists to find. The runtime keeps the
// pipes that splice(2) uses in a sync.Pool and closes them when the
// collector has emptied it, so a collection is run once only they remain.
func (before state) wait(limit time.Duration) string {
	deadline := time.Now().Add(limit)
	pause := 5 * time.Millisecond
	for {
		s, hard := before.leaks()
		if s != "" && !hard {
			collect()
			s, _ = before.leaks()
		}
		if s == "" || !time.Now().Before(deadline) {
			return s
		}
		time.Sleep(pause)
		pause = min(pause*2, 100*time.Millisecond)
	}
}

// warm makes the runtime open the descriptors it keeps for the life of the
// process (the network poller's), so they are not taken for a leak of the
// first test that does network I/O.
func warm() {
	if r, w, err := os.Pipe(); err == nil {
		_ = r.Close()
		_ = w.Close()
	}
}

// Leaks is for TestMain: os.Exit(conntest.Leaks(m)). The soundness of the
// descriptor check rests on one fact: a connection that its owner dropped
// without a close is unreachable, and the next collection runs its finalizer,
// which closes the socket before the check can see it. So Leaks turns the
// collector off for the run (SetGCPercent -1, with a memory limit of 2 GiB as
// a safety net), and counts the collections that happened anyway. If a
// collection ran that Leaks did not force itself (the limit was reached, or a
// test called runtime.GC), the check was defeated, and Leaks fails the
// package and says so. (Garbage grows with -count: past about -count=5 the
// own package needs GOGC set, a developer's choice that weakens the check.)
// A package that cannot stay under the limit has to allocate less, or use
// LeaksAllowingGC with a reason.
//
// The developer's own settings win and weaken the check: GOGC, GOMEMLIMIT,
// a run of benchmarks (-bench), whose timings should pay for the collector,
// and -memprofile, whose profile testing writes after a collection of its own.
// That prints a note on stderr (which go test shows only with -v or for a
// failing package) and fails when the CI environment variable is set, so that
// a runner that sets one of them cannot weaken the check unseen. A package
// that declared LeaksAllowingGC is exempt: it said why it allows collections.
//
// It runs the tests and, if they passed, fails the run when a descriptor is
// open that was not before them, or a goroutine is running that was not and
// is not in the allow-list above, after letting both settle for up to the
// scaled 5 s. A descriptor leak is compared as a set, so a leak masked by an
// unrelated close is still found. Descriptors are checked on Linux only;
// goroutines everywhere. Packages whose tests run in parallel with the
// check's end have none: the check runs after every test has returned.
func Leaks(m *testing.M) int {
	return leaks(m.Run, os.Stderr, testwait.Scale(settle), leaksOptions{memLimit: 2 << 30})
}

// LeaksAllowingGC is Leaks for a package whose tests cannot run without a
// collection (reason says why, and is printed when one ran). Collections run
// finalizers, so a connection dropped without a close may go unseen: the
// descriptor check is best effort there. Goroutines are checked as before. It
// is not failed on a CI run that sets GOGC or the like, as Leaks is: the
// declared reason already says the check is weaker.
func LeaksAllowingGC(m *testing.M, reason string) int {
	return leaks(m.Run, os.Stderr, testwait.Scale(settle), leaksOptions{memLimit: 2 << 30, allowGC: reason})
}

type leaksOptions struct {
	memLimit int64
	allowGC  string // why collections are allowed, or ""
}

// collects counts the collections that the leak check made itself, through
// collect.
var collects atomic.Uint64

// collect is runtime.GC for the leak check and the tests of it: it is not
// taken for a collection that defeated the check.
func collect() {
	collects.Add(1)
	runtime.GC()
}

// gcCounts is how many collections the process has done, by kind. runtime.GC
// that starts a cycle is forced; every other cycle, and one that a runtime.GC
// call only joined, is automatic.
type gcCounts struct{ auto, forced uint64 }

func readGC() gcCounts {
	s := []metrics.Sample{{Name: "/gc/cycles/automatic:gc-cycles"}, {Name: "/gc/cycles/forced:gc-cycles"}}
	metrics.Read(s)
	var c gcCounts
	if s[0].Value.Kind() == metrics.KindUint64 {
		c.auto = s[0].Value.Uint64()
	}
	if s[1].Value.Kind() == metrics.KindUint64 {
		c.forced = s[1].Value.Uint64()
	}
	return c
}

// excused are the collections that tests of the leak check made on purpose.
var excused struct{ auto, forced atomic.Uint64 }

// defeats is how many collections ran since start that this check did not
// make: every automatic cycle, and any forced cycle beyond the collect calls
// (made by a test, say). Exact, as the two kinds are counted apart: a cycle
// that a collect call joined keeps its automatic kind, and is counted.
func defeats(start gcCounts, startCollects, startAutoX, startForcedX uint64) uint64 {
	now := readGC()
	auto := int64(now.auto-start.auto) - int64(excused.auto.Load()-startAutoX)
	forcedExtra := int64(now.forced-start.forced) - int64(collects.Load()-startCollects) - int64(excused.forced.Load()-startForcedX)
	return uint64(max(auto, 0) + max(forcedExtra, 0))
}

// developerChoice says why the run is not Leaks' to tune, or "".
func developerChoice() (why string) {
	if !flag.Parsed() {
		flag.Parse() // m.Run would; the benchmark flag is needed now
	}
	switch {
	case os.Getenv("GOGC") != "":
		return "GOGC is set"
	case os.Getenv("GOMEMLIMIT") != "":
		return "GOMEMLIMIT is set"
	}
	if f := flag.Lookup("test.bench"); f != nil && f.Value.String() != "" {
		return "benchmarks are running"
	}
	if f := flag.Lookup("test.memprofile"); f != nil && f.Value.String() != "" {
		return "a memory profile is written" // testing collects before it writes one
	}
	return ""
}

func leaks(run func() int, stderr io.Writer, limit time.Duration, opt leaksOptions) int {
	weak := developerChoice()
	if weak == "" && opt.allowGC == "" {
		defer debug.SetGCPercent(debug.SetGCPercent(-1))
		defer debug.SetMemoryLimit(debug.SetMemoryLimit(opt.memLimit))
	}
	warm()
	before := take()
	start, startCollects, startAutoX, startForcedX := readGC(), collects.Load(), excused.auto.Load(), excused.forced.Load()
	code := run()
	if code != 0 {
		return code
	}
	leak := before.wait(limit)
	// Counted after the wait: a finalizer can only close a socket after its
	// cycle ran, and wait returns only once the sockets are settled, so every
	// cycle that could have hidden a leak is in the count, also one that was
	// still running when the tests returned.
	ran := defeats(start, startCollects, startAutoX, startForcedX)
	failed := false
	switch {
	case ran == 0:
	case weak != "" && os.Getenv("CI") != "" && opt.allowGC == "":
		fmt.Fprintf(stderr, "conntest: %d collections ran (%s) on a CI run, where the leak check must not be weakened: a connection dropped without a close may have been finalized before the check. Do not set GOGC or GOMEMLIMIT, and do not run benchmarks or write a memory profile, on this run; or let the package declare LeaksAllowingGC with a reason.\n", ran, weak)
		failed = true
	case opt.allowGC != "":
		fmt.Fprintf(stderr, "conntest: %d collections ran, allowed because %s: the descriptor check is best effort\n", ran, opt.allowGC)
	case weak != "":
		fmt.Fprintf(stderr, "conntest: %d collections ran (%s): a connection dropped without a close may have been finalized before the check, so the descriptor check is best effort\n", ran, weak)
	default:
		fmt.Fprintf(stderr, "conntest: the leak check was defeated: %d collections ran during the tests that the check did not force (the heap reached its %d MiB limit, or a test called runtime.GC). A collection runs the finalizers, which close the sockets of connections that were dropped without a close, so a leak of that kind could have gone unseen. Most likely the tests make too much garbage for this run: it grows with -count (here %s), so a long -count needs GOGC set (a developer's choice, best effort) or fewer repeats. Otherwise allocate less in the tests (share big buffers), or use LeaksAllowingGC with a reason.\n", ran, opt.memLimit>>20, countFlag())
		failed = true
	}
	if leak != "" {
		fmt.Fprintf(stderr, "conntest: the tests passed, and left this behind:\n%s\n", leak)
		return 1
	}
	if failed {
		return 1
	}
	return code
}

// countFlag is the -test.count of the run, for a message.
func countFlag() string {
	if f := flag.Lookup("test.count"); f != nil {
		return "-count=" + f.Value.String()
	}
	return "-count unknown"
}

// Check is Leaks for one test. Call it first, so that its cleanup runs last,
// after the test's own. Use it
// where a leak is better pinned to the test that made it than to the
// package (inside Leaks' TestMain, where the collector is off; elsewhere a
// dropped connection may be finalized before the check looks), and never in a test that runs in parallel with others, whose
// descriptors and goroutines it would count.
func Check(t testing.TB) {
	t.Helper()
	before := take()
	t.Cleanup(func() {
		if s := before.wait(testwait.Scale(settle)); s != "" {
			t.Errorf("left this behind:\n%s", s)
		}
	})
}
