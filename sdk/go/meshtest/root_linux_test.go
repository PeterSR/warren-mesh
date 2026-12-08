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

func me(t *testing.T) owner {
	t.Helper()
	o, err := currentOwner()
	if err != nil {
		t.Fatal(err)
	}
	return o
}

func gone(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// A root whose owner is dead is swept: its processes die and it is removed. A
// root of a live owner is left alone, and so is one whose owner's process id
// is alive but is another process (a reused id).
func TestSweepRemovesRootsOfDeadOwners(t *testing.T) {
	parent := newParent(t)
	self := me(t)
	dead := makeRoot(t, parent, "dead", owner{pid: 999999999, start: "1", pidNS: self.pidNS, bootID: self.bootID}.String())
	reused := makeRoot(t, parent, "reused", owner{pid: self.pid, start: self.start + "0", pidNS: self.pidNS, bootID: self.bootID}.String())
	live := makeRoot(t, parent, "live", self.String())
	deadGone, reusedGone, liveGone := sleeper(t, dead), sleeper(t, reused), sleeper(t, live)

	sweep(parent)

	testwait.Closed(t, deadGone, "the process of the dead root to be killed")
	testwait.Closed(t, reusedGone, "the process of the reused id root to be killed")
	for _, r := range []string{dead, reused} {
		if _, err := os.Stat(r); err == nil {
			t.Errorf("%s was not removed", r)
		}
	}
	if _, err := os.Stat(live); err != nil {
		t.Errorf("the root of a live owner was removed: %v", err)
	}
	if gone(liveGone) {
		t.Error("the process of a live owner's root was killed")
	}
}

// A root made by a test of another PID namespace or another boot is not ours to
// judge: its owner looks dead from here and the root stays, processes and all.
func TestSweepLeavesOtherWorldsAlone(t *testing.T) {
	parent := newParent(t)
	self := me(t)
	otherNS := makeRoot(t, parent, "ns", owner{pid: 999999999, start: "1", pidNS: "pid:[1]", bootID: self.bootID}.String())
	otherBoot := makeRoot(t, parent, "boot", owner{pid: 999999999, start: "1", pidNS: self.pidNS, bootID: "another-boot"}.String())
	nsGone, bootGone := sleeper(t, otherNS), sleeper(t, otherBoot)
	sweep(parent)
	for _, r := range []string{otherNS, otherBoot} {
		if _, err := os.Stat(r); err != nil {
			t.Errorf("%s was removed: %v", r, err)
		}
	}
	if gone(nsGone) || gone(bootGone) {
		t.Error("a process of another world was killed")
	}

	// Once such a root is a day old nobody will judge it: it is removed, still
	// without a kill (this host cannot see what runs there).
	old := time.Now().Add(-25 * time.Hour) // testwait:ok a file time in the past, not a wait
	for _, r := range []string{otherNS, otherBoot} {
		if err := os.Chtimes(r, old, old); err != nil {
			t.Fatal(err)
		}
	}
	young := makeRoot(t, parent, "young", owner{pid: 999999999, start: "1", pidNS: "pid:[2]", bootID: self.bootID}.String())
	sweep(parent)
	for _, r := range []string{otherNS, otherBoot} {
		if _, err := os.Stat(r); err == nil {
			t.Errorf("%s, a day old, was not removed", r)
		}
	}
	if _, err := os.Stat(young); err != nil {
		t.Errorf("a young root of another world was removed: %v", err)
	}
	if gone(nsGone) || gone(bootGone) {
		t.Error("a process of another world was killed when its root was removed")
	}
}

// A root with no owner file, an empty one or a garbled one is one being made:
// it stays until it is an hour old.
func TestSweepWaitsForRootsBeingMade(t *testing.T) {
	parent := newParent(t)
	for name, content := range map[string]*string{"none": nil, "empty": new(string), "garbled": ptr("pid 1\n"), "short": ptr("1 2\n")} {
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
	for _, name := range []string{"none", "empty", "garbled", "short"} {
		if _, err := os.Stat(filepath.Join(parent, name)); err != nil {
			t.Errorf("%s: a fresh root was swept: %v", name, err)
		}
	}
	old := time.Now().Add(-2 * time.Hour) // testwait:ok a file time in the past, not a wait
	for _, name := range []string{"none", "empty", "garbled", "short"} {
		if err := os.Chtimes(filepath.Join(parent, name), old, old); err != nil {
			t.Fatal(err)
		}
	}
	sweep(parent)
	for _, name := range []string{"none", "empty", "garbled", "short"} {
		if _, err := os.Stat(filepath.Join(parent, name)); err == nil {
			t.Errorf("%s: an old root with no owner was kept", name)
		}
	}
}

func ptr(s string) *string { return &s }

// The sweep trusts only directories that are this user's and private: a root
// or a parent that others can write to is left alone, and so is a parent with no
// marker.
func TestSweepTrustsOnlyPrivateMarkedDirectories(t *testing.T) {
	parent := newParent(t)
	self := me(t)
	deadOwner := owner{pid: 999999999, start: "1", pidNS: self.pidNS, bootID: self.bootID}.String()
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

// A root that was just made is not swept: its owner file is whole from the first
// moment it can be seen, and names the live test.
func TestNewRootSurvivesASweep(t *testing.T) {
	parent := newParent(t)
	root, err := createRoot(parent)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(root, ownerFile))
	if err != nil {
		t.Fatal(err)
	}
	o, ok := parseOwner(string(raw))
	if !ok || o != me(t) {
		t.Fatalf("owner file %q is not this process's (%+v)", raw, me(t))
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
				root, err := createRoot(parent)
				if err != nil {
					lost <- err.Error()
					return
				}
				if _, err := os.Stat(root); err != nil {
					lost <- "lost " + root
				}
				os.RemoveAll(root)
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

func TestOwnerParsing(t *testing.T) {
	o := me(t)
	back, ok := parseOwner(o.String())
	if !ok || back != o || !o.alive() {
		t.Fatalf("round trip: %+v %v alive=%v", back, ok, o.alive())
	}
	if (owner{pid: o.pid, start: "1"}).alive() || (owner{pid: 999999999, start: "1"}).alive() {
		t.Error("a process that is not the owner is alive")
	}
	for _, bad := range []string{"", "x y z w", "1 2 3", "0 1 2 3", "1 2 3 4 5", "-1 1 2 3"} {
		if _, ok := parseOwner(bad); ok {
			t.Errorf("parseOwner(%q) accepted", bad)
		}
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
	if _, err := newRootIn([]string{unmarked}, "m"); err == nil {
		t.Fatal("an unmarked parent that holds something was used")
	}
	_, err = newRootIn([]string{unmarked}, "m")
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
	_, err = newRootIn([]string{long, unmarked}, "m")
	if err == nil || !strings.Contains(err.Error(), "socket path limit") || !strings.Contains(err.Error(), markerFile) || !strings.Contains(err.Error(), long) {
		t.Fatalf("both reasons expected: %v", err)
	}
	good := filepath.Join(base, "good")
	root, err := newRootIn([]string{long, unmarked, good}, "m")
	if err != nil || filepath.Dir(root) != good {
		t.Fatalf("root %q, err %v", root, err)
	}
}
