package conntest

import (
	"bytes"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testfd"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func TestMain(m *testing.M) { os.Exit(Leaks(m)) }

func tcpPair(t testing.TB) (mine, far net.Conn) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	mine, err = net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	far, err = ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mine.Close(); _ = far.Close() })
	return mine, far
}

func TestConformanceOfTheStandardLibrary(t *testing.T) {
	Conformance(t, Pair{Name: "net.Pipe", New: func(testing.TB) (net.Conn, net.Conn) { return net.Pipe() }})
	Conformance(t, Pair{Name: "tcp", New: tcpPair, HalfClose: true})
	Conformance(t, Pair{Name: "unix", New: SocketPair, HalfClose: true})
}

// failure is a testing.TB that records what a check reports instead of
// failing the real test, so that a check can be shown to fail on a broken
// connection. A fatal report ends the goroutine it is called on.
type failure struct {
	testing.TB
	mu   sync.Mutex
	msgs []string
}

func (f *failure) record(msg string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.msgs = append(f.msgs, msg)
}
func (f *failure) Errorf(format string, args ...any) { f.record(fmt.Sprintf(format, args...)) }
func (f *failure) Error(args ...any)                 { f.record(fmt.Sprint(args...)) }
func (f *failure) Fatalf(format string, args ...any) {
	f.record(fmt.Sprintf(format, args...))
	runtime.Goexit()
}
func (f *failure) Fatal(args ...any) { f.record(fmt.Sprint(args...)); runtime.Goexit() }
func (f *failure) Helper()           {}

// runFailing runs one check against p on a goroutine, and returns what it
// reported. Timeouts are scaled down so that a check that waits for a wake
// that never comes fails in a few seconds.
func runFailing(t *testing.T, name string, p Pair) []string {
	t.Helper()
	t.Setenv("WARREN_TEST_TIMEOUT_SCALE", "0.02")
	for _, c := range checks {
		if c.name != name {
			continue
		}
		f := &failure{TB: t}
		done := make(chan struct{})
		go func() { defer close(done); c.run(f, p) }()
		<-done // the check bounds its own waits
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.msgs
	}
	t.Fatalf("no check %q", name)
	return nil
}

// broken is a connection with one promise broken. Each case below must
// make exactly the check for that promise fail: a check that passes every
// one of them checks nothing.
type broken struct {
	net.Conn
	read       func(c net.Conn, b []byte) (int, error)
	close      func(c net.Conn) error
	closeWrite func(c net.Conn) error
	setWrite   func(c net.Conn, t time.Time) error
	interrupt  func(c net.Conn) // how Interrupt stops it; nil: CloseRead
}

func (b *broken) SetWriteDeadline(t time.Time) error {
	if b.setWrite != nil {
		return b.setWrite(b.Conn, t)
	}
	return b.Conn.SetWriteDeadline(t)
}

func (b *broken) Read(p []byte) (int, error) {
	if b.read != nil {
		return b.read(b.Conn, p)
	}
	return b.Conn.Read(p)
}

func (b *broken) Close() error {
	if b.close != nil {
		return b.close(b.Conn)
	}
	return b.Conn.Close()
}

func (b *broken) CloseWrite() error { return b.closeWrite(b.Conn) }

func (b *broken) SyscallConn() (syscall.RawConn, error) { return b.Conn.(syscall.Conn).SyscallConn() }

type wrapErr struct{ error }

func (w wrapErr) Unwrap() error { return w.error }

func TestChecksFailOnBrokenConnections(t *testing.T) {
	pipe := func(testing.TB) (net.Conn, net.Conn) { return net.Pipe() }
	cases := []struct {
		check string
		mod   func(*broken)
		pair  func(testing.TB) (net.Conn, net.Conn)
		want  string
	}{
		{"ReadStaysInBounds", func(c *broken) {
			c.read = func(c net.Conn, b []byte) (int, error) { n, err := c.Read(b); return n + 1, err }
		}, pipe, "returned n="},
		{"EndOfStreamIsEOF", func(c *broken) {
			c.read = func(c net.Conn, b []byte) (int, error) {
				n, err := c.Read(b)
				if err == io.EOF {
					err = wrapErr{io.EOF}
				}
				return n, err
			}
		}, pipe, "want io.EOF itself"},
		{"PastDeadlineWakesRead", func(c *broken) {
			c.read = func(c net.Conn, b []byte) (int, error) {
				n, err := c.Read(b)
				if err != nil {
					err = io.ErrClosedPipe // not os.ErrDeadlineExceeded
				}
				return n, err
			}
		}, pipe, "os.ErrDeadlineExceeded"},
		{"CloseWakesRead", func(c *broken) {
			c.close = func(net.Conn) error { return nil } // closes nothing
		}, pipe, "waiting for a Read to end on Close"},
		{"HalfClose", func(c *broken) {
			// "Half closes" by closing both ways.
			c.closeWrite = func(c net.Conn) error { return c.Close() }
		}, SocketPair, "want the answer"},
		{"CloseWakesWrite", func(c *broken) {
			c.close = func(net.Conn) error { return nil } // closes nothing
		}, pipe, "to end on Close"},
		{"PastDeadlineWakesWrite", func(c *broken) {
			c.setWrite = func(net.Conn, time.Time) error { return nil } // ignores it
		}, pipe, "to end on a past write deadline"},
		{"FarSeesEOFAfterClose", func(c *broken) {
			c.close = func(net.Conn) error { return nil } // far is never told
		}, SocketPair, "after mine.Close"},
		{"InterruptIsNeitherDataNorEOF", func(c *broken) {
			// An interrupt that reads as the peer's goodbye.
			c.read = func(c net.Conn, b []byte) (int, error) { return 0, io.EOF }
		}, SocketPair, "not io.EOF"},
		{"CloseWakesReadOfBlockingDescription", func(*broken) {}, SocketPair, "made blocking to end on Close"},
		{"InterruptWakesWrite", func(c *broken) {
			c.interrupt = func(net.Conn) {} // stops nothing
		}, SocketPair, "to end on Interrupt"},
		{"InterruptWakesWriteOfBlockingDescription", func(c *broken) {
			// A close does not wake a write that sits in the system call.
			c.interrupt = func(c net.Conn) { _ = c.Close() }
		}, SocketPair, "to end on Interrupt"},
	}
	for _, tc := range cases {
		t.Run(tc.check, func(t *testing.T) {
			p := Pair{Name: "broken", HalfClose: tc.check == "HalfClose", WakesBlocking: true,
				Interrupt: func(c net.Conn) {
					b := c.(*broken)
					if b.interrupt != nil {
						b.interrupt(b.Conn)
						return
					}
					_ = b.Conn.(*net.UnixConn).CloseRead()
				}, New: func(t testing.TB) (net.Conn, net.Conn) {
					a, b := tc.pair(t)
					c := &broken{Conn: a}
					tc.mod(c)
					return c, b
				}}
			msgs := runFailing(t, tc.check, p)
			if len(msgs) == 0 || !strings.Contains(strings.Join(msgs, "\n"), tc.want) {
				t.Fatalf("check %s reported %q, want a message with %q", tc.check, msgs, tc.want)
			}
		})
	}
}

func TestSocketPairFaultsAndBlocking(t *testing.T) {
	mine, far := SocketPair(t)
	Behave(t, far, Silent)
	// A silent far end: a read with a deadline times out, and writes go through.
	if _, err := mine.Write([]byte("into the void")); err != nil {
		t.Fatal(err)
	}
	_ = mine.SetReadDeadline(time.Now().Add(20 * time.Millisecond)) // testwait:ok a Silent far end must not answer, so the read is meant to time out
	if _, err := mine.Read(make([]byte, 1)); !os.IsTimeout(err) {
		t.Fatalf("read from a silent far end: %v, want a timeout", err)
	}
}

func TestBehaveFaults(t *testing.T) {
	t.Run("HalfCloseOnly", func(t *testing.T) {
		mine, far := SocketPair(t)
		Behave(t, far, HalfCloseOnly)
		_ = mine.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read whose bytes are on their way
		if _, err := mine.Read(make([]byte, 1)); err != io.EOF {
			t.Fatalf("got %v, want the far end's FIN as io.EOF", err)
		}
		if _, err := mine.Write([]byte("still open")); err != nil {
			t.Fatalf("write to a far end that only half closed: %v", err)
		}
	})
	t.Run("ResetAfterHead", func(t *testing.T) {
		mine, far := tcpPair(t)
		Behave(t, far, ResetAfterHead)
		_ = mine.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read whose bytes are on their way
		b, err := io.ReadAll(mine)
		if !strings.HasPrefix(string(b), "HTTP/1.1") || err == nil || err == io.EOF {
			t.Fatalf("read %q, %v, want the head and then a reset", b, err)
		}
	})
	t.Run("CloseWhileWriting", func(t *testing.T) {
		mine, far := SocketPair(t)
		Behave(t, far, CloseWhileWriting)
		big := make([]byte, 8<<20)
		_, err := mine.Write(big)
		if err == nil {
			t.Fatal("an 8 MiB write to a far end that closed succeeded")
		}
	})
}

func TestLeaksReportsADescriptorAndAGoroutine(t *testing.T) {
	var out bytes.Buffer
	var keep *os.File
	stop := make(chan struct{})
	code := leaks(func() int {
		var err error
		keep, err = os.Open("/dev/null")
		if err != nil {
			t.Fatal(err)
		}
		go func() { <-stop }()
		return 0
	}, &out, 200*time.Millisecond, leaksOptions{memLimit: 2 << 30})
	if code != 1 {
		t.Fatalf("a run that leaked a descriptor and a goroutine returned %d", code)
	}
	if runtime.GOOS == "linux" && !strings.Contains(out.String(), "/dev/null") {
		t.Errorf("the report does not name the descriptor:\n%s", out.String())
	}
	if !strings.Contains(out.String(), "goroutine still running") {
		t.Errorf("the report does not name the goroutine:\n%s", out.String())
	}
	keep.Close()
	close(stop)
}

// A connection dropped without a close is unreachable, and its finalizer
// would close the socket at the next collection: the check must see it first.
func TestLeaksFindsADroppedConnection(t *testing.T) {
	selfTest(t, func(t *testing.T) {
		if _, err := testfd.Take(); err != nil {
			t.Skip(err)
		}
		var out bytes.Buffer
		code := leaks(func() int {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			if _, err := net.Dial("tcp", ln.Addr().String()); err != nil { // dropped: nothing closes it but its finalizer
				t.Fatal(err)
			}
			return 0
		}, &out, 200*time.Millisecond, leaksOptions{memLimit: 2 << 30})
		if runtime.GOOS == "linux" && code == 0 {
			t.Fatal("a connection that was dropped without a close went unreported")
		}
		collect() // the finalizer closes it now, so the package's own check finds nothing
	})
}

// excuse runs f, a test of the leak check that collects on purpose, and tells
// the package's own check that those collections were not a defeat of it. The
// tests that use it run in a subprocess (selfTest), so that what they excuse,
// which runs every finalizer in the process, cannot hide a leak of the
// package's other tests from its strict check.
func excuse(f func()) {
	before, c := readGC(), collects.Load()
	f()
	after := readGC()
	excused.auto.Add(after.auto - before.auto)
	if d := int64(after.forced-before.forced) - int64(collects.Load()-c); d > 0 {
		excused.forced.Add(uint64(d))
	}
}

// selfTest runs body in a subprocess: the test binary again, for this test
// only. The package's own strict check (TestMain) thus never sees the
// collections that body makes on purpose, and cannot be weakened by them.
func selfTest(t *testing.T, body func(t *testing.T)) {
	t.Helper()
	if os.Getenv("CONNTEST_SELFTEST") == t.Name() {
		t.Cleanup(func() {
			if t.Skipped() {
				fmt.Println(skipMarker) // the parent skips too, instead of passing
			}
		})
		body(t)
		return
	}
	args := []string{"-test.run=^" + regexp.QuoteMeta(t.Name()) + "$", "-test.count=1"}
	if d, ok := t.Deadline(); ok {
		// A little less than the parent has left, so that the child's own
		// alarm, with the stacks of what hung, goes off first.
		args = append(args, "-test.timeout="+max(time.Until(d)-2*time.Second, time.Millisecond).String())
	}
	// The child is its own process with its own settings: the developer's
	// GOGC and GOMEMLIMIT are for the parent (the self-tests set what they
	// test), and the race detector need not sleep at exit. Coverage of what
	// the child runs is not collected.
	var env []string
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "GOGC=") && !strings.HasPrefix(kv, "GOMEMLIMIT=") && !strings.HasPrefix(kv, "GORACE=") {
			env = append(env, kv)
		}
	}
	cmd := exec.Command(os.Args[0], args...)
	race := "atexit_sleep_ms=0"
	if g := os.Getenv("GORACE"); g != "" {
		race = g + " " + race // the developer's options stay
	}
	cmd.Env = append(env, "CONNTEST_SELFTEST="+t.Name(), "GORACE="+race)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if strings.Contains(string(out), skipMarker) {
		t.Skip("skipped in the subprocess")
	}
}

const skipMarker = "CONNTEST_SELFTEST_SKIPPED"

// What a package that allocates past the limit has to be told: a collection
// ran the finalizers, so a connection dropped without a close may have gone
// unseen, and the run fails instead of passing on a weakened check. (The
// auditor's probe: a dropped connection, then a test that allocates a lot.)
func TestLeaksFailsWhenACollectionDefeatedIt(t *testing.T) {
	selfTest(t, func(t *testing.T) {
		var out bytes.Buffer
		var sink []byte
		var code int
		excuse(func() {
			code = leaks(func() int {
				if ln, err := net.Listen("tcp", "127.0.0.1:0"); err == nil {
					defer ln.Close()
					net.Dial("tcp", ln.Addr().String()) // dropped
				}
				for range 64 { // 64 MiB of garbage under a 16 MiB limit
					sink = make([]byte, 1<<20)
				}
				_ = sink
				return 0
			}, &out, testwait.Scale(5*time.Second), leaksOptions{memLimit: 16 << 20})
		})
		collect() // the finalizer closes the dropped connection
		if code != 1 || !strings.Contains(out.String(), "defeated") {
			t.Fatalf("a run whose collector ran returned %d:\n%s", code, out.String())
		}
	})
}

// A package that says why it needs the collector is allowed it, and told.
func TestLeaksAllowingGCSaysWhatItGaveUp(t *testing.T) {
	selfTest(t, func(t *testing.T) {
		var out bytes.Buffer
		var code int
		excuse(func() {
			code = leaks(func() int {
				runtime.GC()
				return 0
			}, &out, 200*time.Millisecond, leaksOptions{memLimit: 2 << 30, allowGC: "a test of ours allocates gigabytes"})
		})
		if code != 0 || !strings.Contains(out.String(), "best effort") || !strings.Contains(out.String(), "gigabytes") {
			t.Fatalf("code %d:\n%s", code, out.String())
		}
	})
}

// A developer's GOGC is respected: the run is not tuned, and a collection is
// reported, not failed.
func TestLeaksRespectsGOGC(t *testing.T) {
	selfTest(t, func(t *testing.T) {
		t.Setenv("GOGC", "100")
		t.Setenv("CI", "")
		var out bytes.Buffer
		var code int
		excuse(func() {
			code = leaks(func() int { runtime.GC(); return 0 }, &out, 200*time.Millisecond, leaksOptions{memLimit: 2 << 30})
		})
		if code != 0 || !strings.Contains(out.String(), "GOGC is set") {
			t.Fatalf("code %d:\n%s", code, out.String())
		}
	})
}

// A collection that is still running when the tests return finalizes the
// dropped connection while the check waits to settle: it must count, though
// it began before the wait. (The auditor's probe: dial, drop, go runtime.GC,
// return.)
func TestLeaksFailsForACollectionStillRunningAtTheEnd(t *testing.T) {
	selfTest(t, func(t *testing.T) {
		if _, err := testfd.Take(); err != nil {
			t.Skip(err)
		}
		var out bytes.Buffer
		var code int
		excuse(func() {
			code = leaks(func() int {
				ln, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				defer ln.Close()
				net.Dial("tcp", ln.Addr().String()) // dropped
				go runtime.GC()
				return 0
			}, &out, testwait.Scale(5*time.Second), leaksOptions{memLimit: 2 << 30})
		})
		if code != 1 || !strings.Contains(out.String(), "defeated") {
			t.Fatalf("a collection that ended after the tests did went uncounted: code %d\n%s", code, out.String())
		}
	})
}

// On a CI run a weakened check is a failure, not a note nobody sees.
func TestLeaksFailsOnCIWhenTheDeveloperWeakenedIt(t *testing.T) {
	selfTest(t, func(t *testing.T) {
		t.Setenv("GOGC", "100")
		t.Setenv("CI", "true")
		var out bytes.Buffer
		var code int
		excuse(func() {
			code = leaks(func() int { runtime.GC(); return 0 }, &out, 200*time.Millisecond, leaksOptions{memLimit: 2 << 30})
		})
		if code != 1 || !strings.Contains(out.String(), "CI run") {
			t.Fatalf("code %d:\n%s", code, out.String())
		}
	})
}

// LeaksAllowingGC is the declared opt-out: a CI run that sets GOGC does not
// fail a package that said why it allows collections.
func TestLeaksAllowingGCIsExemptFromTheCIFailure(t *testing.T) {
	selfTest(t, func(t *testing.T) {
		t.Setenv("GOGC", "100")
		t.Setenv("CI", "true")
		var out bytes.Buffer
		var code int
		excuse(func() {
			code = leaks(func() int { runtime.GC(); return 0 }, &out, 200*time.Millisecond, leaksOptions{memLimit: 2 << 30, allowGC: "a declared reason"})
		})
		if code != 0 || !strings.Contains(out.String(), "a declared reason") {
			t.Fatalf("code %d:\n%s", code, out.String())
		}
	})
}

var survivor net.Conn // keeps a dropped connection reachable, so that its socket stays open

// A defeated run that also leaks says both, and says the defeat first: the
// leak report alone would hide that the check was weakened.
func TestLeaksSaysItWasDefeatedBeforeWhatItFound(t *testing.T) {
	selfTest(t, func(t *testing.T) {
		if _, err := testfd.Take(); err != nil {
			t.Skip(err)
		}
		var out bytes.Buffer
		var code int
		excuse(func() {
			code = leaks(func() int {
				ln, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				defer ln.Close()
				var err2 error
				if survivor, err2 = net.Dial("tcp", ln.Addr().String()); err2 != nil {
					t.Fatal(err2)
				}
				runtime.GC() // a collection the check did not force
				return 0
			}, &out, 200*time.Millisecond, leaksOptions{memLimit: 2 << 30})
		})
		survivor.Close()
		s := out.String()
		d, l := strings.Index(s, "defeated"), strings.Index(s, "left this behind")
		if code != 1 || d < 0 || l < 0 || d > l {
			t.Fatalf("code %d, want both notes with the defeat first:\n%s", code, s)
		}
	})
}

// A memory profile is a developer's choice like -bench: testing collects
// before it writes one.
func TestDeveloperChoiceIncludesAMemoryProfile(t *testing.T) {
	f := flag.Lookup("test.memprofile")
	if f == nil {
		t.Skip("no -test.memprofile flag")
	}
	t.Setenv("GOGC", "") // the earlier choices come first
	t.Setenv("GOMEMLIMIT", "")
	if b := flag.Lookup("test.bench"); b != nil { // -bench comes first too
		oldBench := b.Value.String()
		defer b.Value.Set(oldBench)
		b.Value.Set("")
	}
	old := f.Value.String()
	defer f.Value.Set(old)
	f.Value.Set("x")
	if why := developerChoice(); !strings.Contains(why, "memory profile") {
		t.Fatalf("developerChoice = %q", why)
	}
}

// A test that skips in the subprocess skips in the parent, instead of
// passing there. (This one is always reported as skipped, on purpose.)
func TestSelfTestSkipIsASkipInTheParent(t *testing.T) {
	t.Cleanup(func() {
		if !t.Skipped() {
			t.Error("a child that skipped made a passing parent")
		}
	})
	selfTest(t, func(t *testing.T) { t.Skip("skipping on purpose, to see the parent skip") })
}

func TestLeaksAcceptsWhatSettles(t *testing.T) {
	var out bytes.Buffer
	code := leaks(func() int {
		f, _ := os.Open("/dev/null")
		go func() {
			time.Sleep(100 * time.Millisecond) // testwait:ok a goroutine that is slow to close what it holds
			f.Close()
		}()
		return 0
	}, &out, 3*time.Second, leaksOptions{memLimit: 2 << 30})
	if code != 0 {
		t.Fatalf("a close that is merely late was reported:\n%s", out.String())
	}
}

func TestLeaksFindsASwappedDescriptor(t *testing.T) {
	// A count would not see one descriptor leaked while another was closed.
	if _, err := testfd.Take(); err != nil {
		t.Skip(err)
	}
	a, _ := os.Open("/dev/null")
	var out bytes.Buffer
	var b *os.File
	code := leaks(func() int {
		a.Close()
		b, _ = os.Open("/dev/zero")
		return 0
	}, &out, 200*time.Millisecond, leaksOptions{memLimit: 2 << 30})
	if runtime.GOOS == "linux" && code == 0 {
		t.Fatal("a leaked descriptor went unreported because another one was closed")
	}
	b.Close()
}

func TestLeaksKeepsAFailingRunsCode(t *testing.T) {
	if got := leaks(func() int { return 3 }, io.Discard, 0, leaksOptions{memLimit: 2 << 30}); got != 3 {
		t.Fatalf("got %d, want the run's own code", got)
	}
}
