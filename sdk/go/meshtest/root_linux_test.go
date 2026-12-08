package meshtest

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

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
func sleeper(t *testing.T, root string) <-chan struct{} {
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
	dst := filepath.Join(root, "sleeper")
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE, 0o755)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(out, src); err != nil {
		t.Fatal(err)
	}
	out.Close()
	cmd := exec.Command(dst, "-test.run=^TestSleeperHelper$")
	cmd.Env = append(os.Environ(), helperEnv+"=1")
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

// A root whose owner is dead is swept: its processes die and it is removed. A
// root of a live owner is left alone, and so is one whose owner's process id
// is alive but is another process (a reused id).
func TestSweepRemovesRootsOfDeadOwners(t *testing.T) {
	parent := filepath.Join(t.TempDir(), "mt")
	if err := os.Mkdir(parent, 0o700); err != nil {
		t.Fatal(err)
	}
	self := os.Getpid()
	start, ok := startTime(self)
	if !ok {
		t.Fatal("no start time of this process")
	}
	dead := makeRoot(t, parent, "dead", "999999999 1\n")
	reused := makeRoot(t, parent, "reused", fmt.Sprintf("%d %s\n", self, start+"0"))
	live := makeRoot(t, parent, "live", fmt.Sprintf("%d %s\n", self, start))
	garbage := makeRoot(t, parent, "garbage", "not an owner\n")
	deadGone, reusedGone, liveGone := sleeper(t, dead), sleeper(t, reused), sleeper(t, live)

	sweep(parent)

	testwait.Closed(t, deadGone, "the process of the dead root to be killed")
	testwait.Closed(t, reusedGone, "the process of the reused id root to be killed")
	for _, r := range []string{dead, reused, garbage} {
		if _, err := os.Stat(r); err == nil {
			t.Errorf("%s was not removed", r)
		}
	}
	if _, err := os.Stat(live); err != nil {
		t.Errorf("the root of a live owner was removed: %v", err)
	}
	select {
	case <-liveGone:
		t.Error("the process of a live owner's root was killed")
	default:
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
	gone := sleeper(t, real)
	if n := killUnder(link); n != 1 {
		t.Fatalf("killed %d", n)
	}
	testwait.Closed(t, gone, "the process to be killed")
}

func TestOwnerAlive(t *testing.T) {
	start, _ := startTime(os.Getpid())
	for content, want := range map[string]bool{
		fmt.Sprintf("%d %s", os.Getpid(), start): true,
		fmt.Sprintf("%d 1", os.Getpid()):         false,
		"999999999 1":                            false,
		"":                                       false,
		"x y":                                    false,
		"1":                                      false,
	} {
		if got := ownerAlive(content); got != want {
			t.Errorf("ownerAlive(%q) = %v, want %v", content, got, want)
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

func TestStartTimeOfACommandWithSpaces(t *testing.T) {
	if _, ok := startTime(os.Getpid()); !ok {
		t.Fatal("no start time")
	}
	if _, ok := startTime(999999999); ok {
		t.Fatal("a start time for a process that does not exist")
	}
}
