package meshtest

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// newParent makes a parent directory the sweep accepts: private and marked.
func newParent(t *testing.T) string {
	t.Helper()
	parent := filepath.Join(t.TempDir(), "mt")
	if err := prepareParent(parent); err != nil {
		t.Fatal(err)
	}
	return parent
}

// makeRoot makes <parent>/<name> with an owner file holding content, and
// returns it.
func makeRoot(t *testing.T, parent, name, content string) string {
	t.Helper()
	root := filepath.Join(parent, name)
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, ownerFile), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return root
}

// helperEnv makes the copy of the test binary that sleeper starts block.
const helperEnv = "MESHTEST_SLEEPER"

// TestSleeperHelper is the body of the process sleeper starts: it says it is
// ready and blocks until its standard input closes, which it does when it is
// killed.
func TestSleeperHelper(t *testing.T) {
	if os.Getenv(helperEnv) == "" {
		return
	}
	fmt.Println("ready")
	io.Copy(io.Discard, os.Stdin)
}

// sleeper starts a copy of the test binary, under root, that blocks until it
// is killed. It returns once the process says it runs.
func sleeper(t *testing.T, root string) <-chan struct{} { return sleeperWith(t, root) }

// sleeperWith is sleeper with more variables in the process's environment.
func sleeperWith(t *testing.T, root string, env ...string) <-chan struct{} {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	src, err := os.Open(self)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	out, err := os.CreateTemp(root, "sleeper-*")
	if err != nil {
		t.Fatal(err)
	}
	dst := out.Name()
	if _, err := io.Copy(out, src); err != nil {
		t.Fatal(err)
	}
	out.Close()
	if err := os.Chmod(dst, 0o755); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(dst, "-test.run=^TestSleeperHelper$")
	cmd.Env = append(append(os.Environ(), helperEnv+"=1"), env...)
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	gone := make(chan struct{})
	go func() { cmd.Wait(); close(gone) }()
	t.Cleanup(func() { in.Close(); cmd.Process.Kill(); <-gone })
	buf := make([]byte, len("ready\n"))
	if _, err := io.ReadFull(stdout, buf); err != nil || string(buf) != "ready\n" {
		t.Fatalf("the helper did not start: %v %q", err, buf)
	}
	return gone
}

// hold takes the lock on root's owner file as a live test would, and returns
// the function that releases it.
func hold(t *testing.T, root string) (release func()) {
	t.Helper()
	f, err := fsutil.TryLockFile(filepath.Join(root, ownerFile))
	if err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	rel := func() { once.Do(func() { f.Close() }) }
	t.Cleanup(rel)
	return rel
}

// ago sets the modification time of the paths back by d.
func ago(t *testing.T, d time.Duration, paths ...string) {
	t.Helper()
	old := time.Now().Add(-d) // testwait:ok a file time in the past, not a wait
	for _, p := range paths {
		if err := os.Chtimes(p, old, old); err != nil {
			t.Fatal(err)
		}
	}
}

func gone(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// A root whose owner is gone (its lock is free) is swept: its processes die and
// it is removed. A root whose owner holds the lock is left alone, however old.
func TestSweepRemovesRootsOfDeadOwners(t *testing.T) {
	parent := newParent(t)
	dead := makeRoot(t, parent, "dead", "pid 999999999\n")
	live := makeRoot(t, parent, "live", "pid 1\n")
	hold(t, live)
	ago(t, 72*time.Hour, live, filepath.Join(live, ownerFile))
	deadGone, liveGone := sleeper(t, dead), sleeper(t, live)

	sweep(parent)

	testwait.Closed(t, deadGone, "the process of the dead root to be killed")
	if _, err := os.Stat(dead); err == nil {
		t.Errorf("%s was not removed", dead)
	}
	if _, err := os.Stat(live); err != nil {
		t.Errorf("the root of a live owner, three days old, was removed: %v", err)
	}
	if gone(liveGone) {
		t.Error("the process of a live owner's root was killed")
	}
}

// The lock is the whole judgement: a root is kept while it is held, and swept
// once it is released, with no age to wait for.
func TestSweepFollowsTheLock(t *testing.T) {
	parent := newParent(t)
	root := makeRoot(t, parent, "r", "pid 1\n")
	release := hold(t, root)
	sweep(parent)
	if _, err := os.Stat(root); err != nil {
		t.Fatalf("a held root was swept: %v", err)
	}
	release()
	sweep(parent)
	if _, err := os.Stat(root); err == nil {
		t.Fatal("a released root was kept")
	}
}

// The lock holder script of TestSweepKeepsARootOfAnotherPIDNamespace.
const holdEnv = "MESHTEST_HOLD"

// TestLockHolderHelper takes the lock on the owner file named by the
// environment, says so, and holds it until its standard input closes.
func TestLockHolderHelper(t *testing.T) {
	path := os.Getenv(holdEnv)
	if path == "" {
		return
	}
	f, err := fsutil.TryLockFile(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	fmt.Println("ready")
	io.Copy(io.Discard, os.Stdin)
}

// A live test in another PID namespace is never taken for dead: its lock
// is held, whatever its pid looks like from here and however old its root is.
func TestSweepKeepsARootOfAnotherPIDNamespace(t *testing.T) {
	if _, err := exec.LookPath("unshare"); err != nil {
		t.Skip("unshare is not installed")
	}
	parent := newParent(t)
	root := makeRoot(t, parent, "ns", "pid 1\npidns pid:[1]\n")
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("unshare", "--user", "--map-current-user", "--pid", "--fork", "--mount-proc", self, "-test.run=^TestLockHolderHelper$")
	cmd.Env = append(os.Environ(), holdEnv+"="+filepath.Join(root, ownerFile))
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var errs strings.Builder
	cmd.Stderr = &errs
	if err := cmd.Start(); err != nil {
		t.Skipf("cannot start a process in a new PID namespace: %v", err)
	}
	done := make(chan struct{})
	go func() { cmd.Wait(); close(done) }()
	t.Cleanup(func() { in.Close(); cmd.Process.Kill(); <-done })
	buf := make([]byte, len("ready\n"))
	if _, err := io.ReadFull(out, buf); err != nil || string(buf) != "ready\n" {
		// Wait for the process before reading its error output, which its copier
		// goroutine writes until then.
		in.Close()
		cmd.Process.Kill()
		<-done
		t.Skipf("cannot hold a lock in a new PID namespace: %v %q %s", err, buf, errs.String())
	}
	ago(t, 72*time.Hour, root, filepath.Join(root, ownerFile))
	sweep(parent)
	if _, err := os.Stat(root); err != nil {
		t.Fatalf("the root of a live test in another PID namespace was removed: %v", err)
	}
	in.Close()
	testwait.Closed(t, done, "the holder to end")
	sweep(parent)
	if _, err := os.Stat(root); err == nil {
		t.Fatal("the root was kept after its holder ended")
	}
}

// A root with no owner file, or an empty one, is one being made: it stays
// until it is an hour old. One with any text and a free lock is a dead owner's.
func TestSweepWaitsForRootsBeingMade(t *testing.T) {
	parent := newParent(t)
	for name, content := range map[string]*string{"none": nil, "empty": new(string)} {
		root := filepath.Join(parent, name)
		if err := os.Mkdir(root, 0o700); err != nil {
			t.Fatal(err)
		}
		if content != nil {
			if err := os.WriteFile(filepath.Join(root, ownerFile), []byte(*content), 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	sweep(parent)
	for _, name := range []string{"none", "empty"} {
		if _, err := os.Stat(filepath.Join(parent, name)); err != nil {
			t.Errorf("%s: a fresh root was swept: %v", name, err)
		}
	}
	ago(t, 2*time.Hour, filepath.Join(parent, "none"), filepath.Join(parent, "empty"))
	sweep(parent)
	for _, name := range []string{"none", "empty"} {
		if _, err := os.Stat(filepath.Join(parent, name)); err == nil {
			t.Errorf("%s: an old root with no owner was kept", name)
		}
	}
}

// The sweep trusts only directories that are this user's and private: a root
// or a parent that others can write to is left alone, and so is a parent with no
// marker.
func TestSweepTrustsOnlyPrivateMarkedDirectories(t *testing.T) {
	parent := newParent(t)
	deadOwner := "pid 999999999\n"
	open := makeRoot(t, parent, "open", deadOwner)
	if err := os.Chmod(open, 0o770); err != nil {
		t.Fatal(err)
	}
	sweep(parent)
	if _, err := os.Stat(open); err != nil {
		t.Errorf("a group writable root was swept: %v", err)
	}

	bare := filepath.Join(t.TempDir(), "mt")
	if err := os.Mkdir(bare, 0o700); err != nil {
		t.Fatal(err)
	}
	stranger := makeRoot(t, bare, "stranger", deadOwner)
	sweep(bare)
	if _, err := os.Stat(stranger); err != nil {
		t.Errorf("a directory in an unmarked parent was swept: %v", err)
	}
	if err := prepareParent(bare); err == nil || !strings.Contains(err.Error(), markerFile) {
		t.Errorf("an unmarked parent that holds something: err = %v, want a refusal naming the marker", err)
	}

	loose := filepath.Join(t.TempDir(), "mt")
	if err := os.Mkdir(loose, 0o777); err != nil {
		t.Fatal(err)
	}
	os.Chmod(loose, 0o777)
	if err := prepareParent(loose); err == nil || !strings.Contains(err.Error(), "others cannot write") {
		t.Errorf("a world writable parent: err = %v", err)
	}
}

// A root that was just made is not swept: its owner file is whole and locked
// from the first moment it can be seen, and names the live test. Once the lock
// is let go the root is a dead owner's.
func TestNewRootSurvivesASweep(t *testing.T) {
	parent := newParent(t)
	root, lock, err := createRoot(parent)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	raw, err := os.ReadFile(filepath.Join(root, ownerFile))
	if err != nil {
		t.Fatal(err)
	}
	if want := fmt.Sprintf("pid %d\n", os.Getpid()); !strings.HasPrefix(string(raw), want) {
		t.Fatalf("owner file %q does not begin %q", raw, want)
	}
	// The owner file was published by rename: only the whole file is there, and
	// no temporary one is left.
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 1 || entries[0].Name() != ownerFile {
		t.Fatalf("the root holds %v, want only %s (%v)", entries, ownerFile, err)
	}
	sweep(parent)
	if _, err := os.Stat(root); err != nil {
		t.Fatalf("a live root was swept: %v", err)
	}
	lock.Close()
	sweep(parent)
	if _, err := os.Stat(root); err == nil {
		t.Fatal("a root whose owner let go was kept")
	}
}

// Roots made while others sweep the same parent are never lost.
func TestConcurrentCreateAndSweep(t *testing.T) {
	parent := newParent(t)
	rounds := 150
	if testing.Short() {
		rounds = 40
	}
	var stop atomic.Bool
	var sweepers sync.WaitGroup
	for i := 0; i < 3; i++ {
		sweepers.Add(1)
		go func() {
			defer sweepers.Done()
			for !stop.Load() {
				sweep(parent)
			}
		}()
	}
	lost := make(chan string, 1000)
	var makers sync.WaitGroup
	for i := 0; i < 3; i++ {
		makers.Add(1)
		go func() {
			defer makers.Done()
			for j := 0; j < rounds; j++ {
				root, lock, err := createRoot(parent)
				if err != nil {
					lost <- err.Error()
					return
				}
				if _, err := os.Stat(root); err != nil {
					lost <- "lost " + root
				}
				os.RemoveAll(root)
				lock.Close()
			}
		}()
	}
	makers.Wait()
	stop.Store(true)
	sweepers.Wait()
	close(lost)
	for msg := range lost {
		t.Error(msg)
	}
}

// A symbolic link in the way of the root does not hide its processes: the
// executable /proc reports is resolved.
func TestKillUnderResolvesSymlinks(t *testing.T) {
	real := t.TempDir()
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	g := sleeper(t, real)
	if n := killUnder(link); n != 1 {
		t.Fatalf("killed %d", n)
	}
	testwait.Closed(t, g, "the process to be killed")
}

// A directory whose name only begins with the root's is not under it.
func TestKillUnderMatchesWholeDirectories(t *testing.T) {
	parent := t.TempDir()
	root, sibling := filepath.Join(parent, "root"), filepath.Join(parent, "rootx")
	for _, d := range []string{root, sibling} {
		if err := os.Mkdir(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	inRoot, inSibling := sleeper(t, root), sleeper(t, sibling)
	if n := killUnder(root); n != 1 {
		t.Fatalf("killed %d", n)
	}
	testwait.Closed(t, inRoot, "the process under the root to be killed")
	if gone(inSibling) {
		t.Fatal("a process under a sibling directory was killed")
	}
}

// A Program that is a script runs from a shell outside the root; the node's
// directories in its environment find it.
func TestKillUnderFindsProcessesByTheirNodeEnvironment(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	byEnv := sleeperWith(t, outside, "WARREN_STATE_DIR="+filepath.Join(root, "a.d", "s"))
	other := sleeperWith(t, outside, "WARREN_STATE_DIR="+root+"x/s")
	unrelated := sleeperWith(t, outside, "WARREN_STATE_DIR="+filepath.Join(outside, "s"))
	if n := killUnder(root); n != 1 {
		t.Fatalf("killed %d", n)
	}
	testwait.Closed(t, byEnv, "the process with the node's environment to be killed")
	if gone(other) || gone(unrelated) {
		t.Fatal("a process that is not under the root was killed")
	}
}

// The socket budget counts the mesh name: a name that fits is accepted, one
// byte more is not, and the longest name of Warren's (16 bytes) fits under
// /tmp's parent.
func TestSocketBudget(t *testing.T) {
	short := "/tmp/mt1000" // tmp:ok the budget of the short fallback parent
	if !fits(short, strings.Repeat("x", 16)) {
		t.Error("a 16 byte mesh name does not fit under /tmp")
	}
	long := "/var/tmp/" + strings.Repeat("d", 40) + "/mt1000"
	if fits(long, "m") {
		t.Error("a long parent fits")
	}
	if n := maxMesh(short); !fits(short, strings.Repeat("x", n)) || fits(short, strings.Repeat("x", n+1)) {
		t.Errorf("maxMesh(%s) = %d is not the limit", short, n)
	}
}

func TestStartTime(t *testing.T) {
	if _, ok := startTime(os.Getpid()); !ok {
		t.Fatal("no start time")
	}
	if _, ok := startTime(999999999); ok {
		t.Fatal("a start time for a process that does not exist")
	}
}

// When no parent can be used, the error says why each one cannot, and does not
// blame the mesh name unless that is the reason. This is the probe of an
// unmarked, non-empty /tmp/mt<uid>, under a directory of the test's own.
func TestNewRootSaysWhyAParentWasNotUsed(t *testing.T) {
	// A short base, so that the mesh name fits: under t.TempDir it would not.
	base, err := os.MkdirTemp("/tmp", "wt") // tmp:ok a short path for unix sockets, the limit is 107 bytes
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(base) })
	unmarked := filepath.Join(base, "mt1000")
	if err := os.MkdirAll(filepath.Join(unmarked, "something"), 0o700); err != nil {
		t.Fatal(err)
	}
	_, _, err = newRootIn([]string{unmarked}, "m")
	if err == nil {
		t.Fatal("an unmarked parent that holds something was used")
	}
	for _, want := range []string{unmarked, markerFile, "set TMPDIR"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error lacks %q: %v", want, err)
		}
	}
	if strings.Contains(err.Error(), "too long") || strings.Contains(err.Error(), "socket path limit") {
		t.Errorf("the mesh name is blamed for a parent that is not usable: %v", err)
	}

	// Each candidate gets its line: one that is too long for the mesh name, one
	// that is not usable. A third that works is used.
	long := filepath.Join(base, strings.Repeat("d", 60), "mt1000")
	_, _, err = newRootIn([]string{long, unmarked}, "m")
	if err == nil || !strings.Contains(err.Error(), "socket path limit") || !strings.Contains(err.Error(), markerFile) || !strings.Contains(err.Error(), long) {
		t.Fatalf("both reasons expected: %v", err)
	}
	good := filepath.Join(base, "good")
	root, lock, err := newRootIn([]string{long, unmarked, good}, "m")
	if err != nil || filepath.Dir(root) != good {
		t.Fatalf("root %q, err %v", root, err)
	}
	lock.Close()
}
