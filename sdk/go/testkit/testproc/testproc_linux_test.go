package testproc

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// TestKilledOwnerLeavesNoChildren runs a helper test binary that starts a
// child (attached) and a grandchild in its own process group, then kills the
// helper with SIGKILL, so no cleanup runs. The child must die with it, and
// the watchdog must take the grandchild and the directory.
func TestKilledOwnerLeavesNoChildren(t *testing.T) {
	if dir := os.Getenv("TESTPROC_HELPER"); dir != "" {
		helper(t, dir)
		return
	}
	parent := t.TempDir()
	helperCmd := exec.Command(os.Args[0], "-test.run=^TestKilledOwnerLeavesNoChildren$")
	helperCmd.Env = append(os.Environ(), "TESTPROC_HELPER="+parent)
	if err := helperCmd.Start(); err != nil {
		t.Fatal(err)
	}
	pidsFile := ""
	testwait.For(t, "helper started its processes", func() bool {
		m, _ := filepath.Glob(filepath.Join(parent, "wrun-*", "pids"))
		if len(m) == 1 {
			pidsFile = m[0]
			raw, _ := os.ReadFile(pidsFile)
			return strings.Count(string(raw), "\n") == 2
		}
		return false
	})
	raw, _ := os.ReadFile(pidsFile)
	f := strings.Fields(string(raw))
	child, _ := strconv.Atoi(f[0])
	grandchild, _ := strconv.Atoi(f[1])
	t.Cleanup(func() { _ = syscall.Kill(child, syscall.SIGKILL); _ = syscall.Kill(grandchild, syscall.SIGKILL) })

	_ = helperCmd.Process.Kill()
	_ = helperCmd.Wait()
	testwait.For(t, "attached child gone", func() bool { return gone(child) })
	testwait.For(t, "grandchild gone", func() bool { return gone(grandchild) })
	testwait.For(t, "directory removed", func() bool {
		m, _ := filepath.Glob(filepath.Join(parent, "wrun-*"))
		return len(m) == 0
	})
}

// TestSweepTakesDeadOwnersProcesses covers a run whose watchdog died too:
// the next run's Sweep kills what runs under a directory with a dead owner
// and leaves a live owner's directory alone.
func TestSweepTakesDeadOwnersProcesses(t *testing.T) {
	parent := t.TempDir()
	dead := filepath.Join(parent, "wrun-dead")
	live := filepath.Join(parent, "wrun-live")
	for dir, owner := range map[string]string{dead: "1 1", live: selfIdentity()} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, ownerFile), []byte(owner), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	start := func(dir string) *exec.Cmd {
		cmd := exec.Command("sleep", "300")
		cmd.Env = []string{"HOME=" + dir}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		go func() { _ = cmd.Wait() }()
		t.Cleanup(func() { _ = cmd.Process.Kill() })
		// Start returns while the child is still inside exec: its
		// environment and executable are not yet readable from /proc, and
		// Sweep would not see it as running under dir. Sweep is a scan of
		// what already runs, so the test makes the precondition hold first.
		testwait.For(t, "child visible under its directory", func() bool {
			env, _ := os.ReadFile("/proc/" + strconv.Itoa(cmd.Process.Pid) + "/environ")
			return strings.Contains(string(env), "HOME="+dir)
		})
		return cmd
	}
	orphan, kept := start(dead), start(live)
	Sweep(parent, "wrun-")
	testwait.For(t, "orphan swept", func() bool { return gone(orphan.Process.Pid) })
	if gone(kept.Process.Pid) {
		t.Fatal("a live owner's process was killed")
	}
	if _, err := os.Stat(dead); !os.IsNotExist(err) {
		t.Fatalf("dead owner's directory left: %v", err)
	}
	if _, err := os.Stat(live); err != nil {
		t.Fatalf("live owner's directory removed: %v", err)
	}
}

func helper(t *testing.T, parent string) {
	dir, _, err := MkdirOwned(parent, "wrun-")
	if err != nil {
		t.Fatal(err)
	}
	child := exec.Command("sleep", "300")
	child.Env = []string{"HOME=" + dir}
	Attach(child)
	grandchild := exec.Command("sleep", "300")
	grandchild.Env = []string{"HOME=" + dir}
	grandchild.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	if err := grandchild.Start(); err != nil {
		t.Fatal(err)
	}
	pids := strconv.Itoa(child.Process.Pid) + "\n" + strconv.Itoa(grandchild.Process.Pid) + "\n"
	if err := os.WriteFile(filepath.Join(dir, "pids"), []byte(pids), 0o600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Minute) // testwait:ok the helper process must stay alive until the test kills it
}

func gone(pid int) bool {
	raw, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	return err != nil || strings.Contains(string(raw), ") Z ")
}

// A directory with no owner file is never ours: however old it is and
// whatever process uses it, a sweep leaves it, and a prefix that is not
// distinctive sweeps nothing at all.
func TestSweepLeavesUnmarkedDirectories(t *testing.T) {
	parent := t.TempDir()
	unmarked := filepath.Join(parent, "wrun-unmarked")
	other := filepath.Join(parent, "i-someone-elses")
	for _, d := range []string{unmarked, other} {
		if err := os.Mkdir(d, 0o700); err != nil {
			t.Fatal(err)
		}
		old := time.Unix(1_000_000_000, 0)
		if err := os.Chtimes(d, old, old); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command("sleep", "300")
	cmd.Env = []string{"HOME=" + unmarked}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { _ = cmd.Wait() }()
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	Sweep(parent, "wrun-")
	Sweep(parent, "i")
	Sweep(parent, "")
	if gone(cmd.Process.Pid) {
		t.Fatal("a process using an unmarked directory was killed")
	}
	for _, d := range []string{unmarked, other} {
		if _, err := os.Stat(d); err != nil {
			t.Fatalf("an unmarked directory was removed: %v", err)
		}
	}
	if _, _, err := MkdirOwned(parent, "i"); err == nil {
		t.Fatal("a prefix that is not distinctive was accepted")
	}
}

// Sweep running against MkdirOwned never removes a live directory: the owner
// file is complete when it appears, and one that does not parse is not
// taken for a dead owner.
func TestSweepNeverRemovesALiveDirectory(t *testing.T) {
	if testing.Short() {
		t.Skip("takes a while")
	}
	parent := t.TempDir()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					Sweep(parent, "wlive-")
				}
			}
		}()
	}
	lost := 0
	for range 800 {
		dir, release, err := MkdirOwned(parent, "wlive-")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(dir); err != nil {
			lost++
		}
		release()
	}
	close(stop)
	wg.Wait()
	if lost != 0 {
		t.Fatalf("%d live directories were removed by a concurrent sweep", lost)
	}
}

func TestUnparsedOwnerIsNotDead(t *testing.T) {
	for _, owner := range []string{"", "12", "x 1", "0 1", "-3 1", "12 a b"} {
		if !alive(owner) {
			t.Errorf("owner %q was taken for dead", owner)
		}
	}
	if alive("999999999 1") {
		t.Error("a parseable owner that is gone was taken for alive")
	}
}

// The state a concurrent Sweep could see while an owner file is being
// written, held still: an empty file, or half of the identity.
func TestSweepLeavesAHalfWrittenOwner(t *testing.T) {
	parent := t.TempDir()
	for name, content := range map[string]string{"whalf-empty": "", "whalf-pid": "123"} {
		dir := filepath.Join(parent, name)
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, ownerFile), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	Sweep(parent, "whalf-")
	for _, name := range []string{"whalf-empty", "whalf-pid"} {
		if _, err := os.Stat(filepath.Join(parent, name)); err != nil {
			t.Errorf("%s was removed: %v", name, err)
		}
	}
}
