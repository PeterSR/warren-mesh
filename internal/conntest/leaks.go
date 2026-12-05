package conntest

import (
	"fmt"
	"io"
	"os"
	"runtime"
	"runtime/debug"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/testfd"
	"github.com/warren-mesh/warren-mesh/internal/testwait"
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
			runtime.GC()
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

// Leaks is for TestMain: os.Exit(conntest.Leaks(m)). It turns the collector
// off for the run (unless the heap nears 2 GiB, as a safety net), so that no
// finalizer closes the socket of a connection that was dropped without a
// close before the check can see it. It runs the tests and,
// if they passed, fails the run when a descriptor is open that was not
// before them, or a goroutine is running that was not and is not in the
// allow-list above, after letting both settle for up to the scaled 5 s. A
// descriptor leak is compared as a set, so a leak masked by an unrelated
// close is still found. Descriptors are checked on Linux only; goroutines
// everywhere. Packages whose tests run in parallel with the check's end
// have none: the check runs after every test has returned.
func Leaks(m *testing.M) int { return leaks(m.Run, os.Stderr, testwait.Scale(settle)) }

func leaks(run func() int, stderr io.Writer, limit time.Duration) int {
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	defer debug.SetMemoryLimit(debug.SetMemoryLimit(2 << 30))
	warm()
	before := take()
	code := run()
	if code != 0 {
		return code
	}
	if s := before.wait(limit); s != "" {
		fmt.Fprintf(stderr, "conntest: the tests passed, and left this behind:\n%s\n", s)
		return 1
	}
	return code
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
