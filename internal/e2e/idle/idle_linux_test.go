// Package idle_test is the idle budget: a Warren and its supervisor, with two
// running Programs and nothing changing, do no file writes (but logs) and
// start no process (docs/architecture.md, "Steady state").
//
// Warren runs as its own process, as the supervisor starts it, so this
// test sees it from outside: through the files it keeps and the processes it
// starts. The supervisor runs in this process, so its process starts are read
// from the process backend's counter. The store's query counter
// (store.Store.Queries) lives in Warren's process and is not reachable from
// here; it is covered by a unit test in internal/store, and a store query
// that writes would still show up as a changed file.
package idle_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/artifact"
	"github.com/warren-mesh/warren-mesh/internal/daemon"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/platform"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor/process"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// The budgets. Each is zero because the contract says "no": raising one is a
// reviewed change that names the periodic work it allows.
const (
	// maxChangedFiles bounds the files and directories outside the allow-list
	// that may be added, removed or changed (inode, mtime, ctime or size)
	// during the window. It covers every file of the state directory, the
	// runtime directory and the artifact library.
	maxChangedFiles = 0
	// maxSupervisorStarts bounds the launches the process backend attempts
	// during the window (process.Starts).
	maxSupervisorStarts = 0
	// maxNewProcesses bounds the processes that appear anywhere below this
	// test process during the window (Warren, the Programs, their helpers and
	// anything they fork), sampled every samplePeriod.
	maxNewProcesses = 0
)

const (
	// observeWindow covers one full pass of the daemon (ten ticks of 2 s,
	// internal/daemon/fullpass.go) plus a tick of margin, and more than a
	// hundred of the supervisor's 150 ms polls.
	observeWindow = 24 * time.Second
	// settleQuiet is how long the files must have stayed unchanged before the
	// window starts, so the start-up writes (claims, refs, status) are done.
	// It is longer than the 10 s least interval between two published
	// versions of a Program's Status (internal/daemon/publish.go) plus a
	// 2 s tick: a Program that went from starting to running just after its
	// first Status was published has its running Status held back that long,
	// and that is a change, not idleness.
	settleQuiet = 13 * time.Second
	// samplePeriod is how often the window samples the process tree, so a
	// short-lived process is seen even though it has exited by the end.
	samplePeriod = 50 * time.Millisecond
)

func TestMain(m *testing.M) {
	// The supervisor runs in this process, and the process backend starts
	// its helpers through this executable.
	if ok, err := process.RunHelper(os.Args[1:]); ok {
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	home, err := isolateHome()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	code := m.Run()
	_ = os.RemoveAll(home)
	os.Exit(code)
}

// isolateHome points HOME at a temporary directory, so the Warren the test
// launches keeps its machine-wide artifact library there, not in the user's
// home. The Go caches stay where they were. (Duplicated from the self-update
// test: a helper shared by two test-only packages is not worth a package.)
func isolateHome() (string, error) {
	for _, name := range []string{"GOCACHE", "GOMODCACHE", "GOPATH"} {
		if os.Getenv(name) != "" {
			continue
		}
		out, err := exec.Command("go", "env", name).Output()
		if err != nil {
			return "", err
		}
		os.Setenv(name, strings.TrimSpace(string(out)))
	}
	home, err := os.MkdirTemp("", "warren-home-")
	if err != nil {
		return "", err
	}
	return home, os.Setenv("HOME", home)
}

func goBuild(t *testing.T, out, pkg string) supervisor.Binary {
	t.Helper()
	build := exec.Command("go", "build", "-o", out, pkg)
	build.Env = append(os.Environ(), "GOWORK=off")
	if raw, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build %s: %v\n%s", pkg, err, raw)
	}
	hash, err := fsutil.SHA256File(out)
	if err != nil {
		t.Fatal(err)
	}
	return supervisor.Binary{Path: out, SHA256: hash}
}

func control(t *testing.T, socket, method, path string, body any) ([]byte, error) {
	t.Helper()
	var raw []byte
	if body != nil {
		raw, _ = json.Marshal(body)
	}
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}}
	defer transport.CloseIdleConnections()
	client := http.Client{Transport: transport, Timeout: 5 * time.Second}
	req, _ := http.NewRequest(method, "http://warren/v1/control/"+path, bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err = io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return raw, fmt.Errorf("%s: %s", resp.Status, raw)
	}
	return raw, err
}

// fileState is what a file's change would alter: a write changes mtime, ctime
// or size, and a replacement changes the inode.
type fileState struct {
	Ino          uint64
	Mtime, Ctime int64
	Size         int64
}

type snapshot map[string]fileState

// takeSnapshot lists every file and directory under roots. A path that
// vanishes while it is walked is left out, which compares as a removal.
func takeSnapshot(t *testing.T, roots ...string) snapshot {
	t.Helper()
	snap := snapshot{}
	for _, root := range roots {
		err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
			if err != nil {
				if os.IsNotExist(err) {
					return nil
				}
				return err
			}
			fi, err := d.Info()
			if err != nil {
				if os.IsNotExist(err) {
					return nil
				}
				return err
			}
			st := fi.Sys().(*syscall.Stat_t)
			snap[path] = fileState{Ino: st.Ino, Mtime: st.Mtim.Nano(), Ctime: st.Ctim.Nano(), Size: st.Size}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return snap
}

// changes lists the paths that differ between two snapshots, outside the
// allow-list.
func changes(before, after snapshot, allowed func(string) bool) []string {
	var out []string
	for path, b := range before {
		a, ok := after[path]
		switch {
		case allowed(path):
		case !ok:
			out = append(out, "removed "+path)
		case a != b:
			out = append(out, fmt.Sprintf("changed %s: %+v -> %+v", path, b, a))
		}
	}
	for path := range after {
		if _, ok := before[path]; !ok && !allowed(path) {
			out = append(out, "added "+path)
		}
	}
	slices.Sort(out)
	return out
}

// proc identifies a process for the length of this test: the pid alone can be
// reused, the start time cannot be the same one.
type proc struct {
	pid   int
	start string
}

// descendants lists the live descendants of this process, from /proc, with
// the command name for the report.
func descendants(t *testing.T) map[proc]string {
	t.Helper()
	entries, err := os.ReadDir("/proc")
	if err != nil {
		t.Fatal(err)
	}
	type info struct {
		ppid  int
		start string
		comm  string
	}
	all := map[int]info{}
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		raw, err := os.ReadFile("/proc/" + e.Name() + "/stat")
		if err != nil {
			continue // exited since the listing
		}
		// pid (comm) state ppid ... starttime(22): comm may hold spaces and
		// parentheses, so parse from the last ')'.
		s := string(raw)
		open, end := strings.IndexByte(s, '('), strings.LastIndexByte(s, ')')
		if open < 0 || end < open {
			continue
		}
		fields := strings.Fields(s[end+1:])
		if len(fields) < 20 {
			continue
		}
		ppid, _ := strconv.Atoi(fields[1])
		all[pid] = info{ppid: ppid, start: fields[19], comm: s[open+1 : end]}
	}
	out := map[proc]string{}
	parents := map[int]bool{os.Getpid(): true}
	for grew := true; grew; {
		grew = false
		for pid, in := range all {
			if parents[in.ppid] && !parents[pid] {
				parents[pid] = true
				out[proc{pid, in.start}] = in.comm
				grew = true
			}
		}
	}
	return out
}

// allowedPath lists what may change during idle, each with the reason. The
// state directory is where Warren, the supervisor and the programs keep their
// files, the runtime directory holds their sockets.
func allowedPath(stateDir string) func(string) bool {
	logs := filepath.Join(stateDir, "logs") + string(filepath.Separator)
	return func(path string) bool {
		// Logs are the one thing the contract lets an idle node write: the
		// supervisor timestamps each line a program prints into its log
		// file, and a quiet program prints nothing, but a log line is never
		// a defect. The logs directory itself is included for the same
		// reason (a rotation would change it).
		return strings.HasPrefix(path+string(filepath.Separator), logs)
	}
}

func TestIdleNodeIsQuiet(t *testing.T) {
	root, err := os.MkdirTemp("", "idle")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	bins := filepath.Join(root, "bins")
	if err := os.MkdirAll(bins, 0o700); err != nil {
		t.Fatal(err)
	}
	warren := goBuild(t, filepath.Join(bins, "warren"), "../../../cmd/warren")
	sleeper := filepath.Join(bins, "sleeper")
	goBuild(t, sleeper, "../../../cmd/warren/testdata/sleeper")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	hash, err := fsutil.SHA256File(exe)
	if err != nil {
		t.Fatal(err)
	}

	seed := supervisor.Seed{Mesh: "alpha", StateDir: filepath.Join(root, "s"), RuntimeDir: filepath.Join(root, "r"), Token: supervisor.Nonce(),
		Supervisor: supervisor.Binary{Path: exe, SHA256: hash}, Warren: supervisor.Warren{Current: warren}}
	if err := os.MkdirAll(seed.StateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := supervisor.WriteSeed(seed); err != nil {
		t.Fatal(err)
	}
	logFile, err := os.Create(filepath.Join(root, "supervisor.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	cfg := supervisor.Config{ProgramConfig: supervisor.ProgramConfig{Seed: seed, Backend: process.New(seed),
		Name: "exec", BackendName: "exec", Version: "test", Log: slog.New(slog.NewTextHandler(logFile, nil))},
		ReadyWindow: 60 * time.Second, ConfirmWindow: 30 * time.Second, Probation: time.Second, CheckTimeout: 30 * time.Second}
	go func() { done <- supervisor.Run(ctx, cfg) }()
	t.Cleanup(func() {
		if t.Failed() {
			for _, p := range []string{filepath.Join(root, "supervisor.log"), supervisor.LogPath(seed.StateDir, "warren", "i1")} {
				if raw, err := os.ReadFile(p); err == nil {
					t.Logf("%s:\n%s", p, raw)
				}
			}
		}
		cancel()
		testwait.Recv(t, done, "the supervisor to stop")
		// The process backend leaves its programs running when the supervisor
		// stops: stop Warren by its record, then whatever else is left.
		stopCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		backend := process.New(seed)
		if s, err := supervisor.ReadSeed(supervisor.SeedPath(seed.StateDir)); err == nil {
			_ = backend.Stop(stopCtx, supervisor.Launch{Binary: s.Warren.Current, Mesh: s.Mesh, Nonce: s.Warren.Launch}, 0)
		}
		stopDescendants(t)
	})

	sock := filepath.Join(seed.RuntimeDir, "control.sock")
	testwait.For(t, "Warren to answer", func() bool {
		_, err := control(t, sock, http.MethodGet, "status", nil)
		return err == nil
	})
	if _, err := control(t, sock, http.MethodPost, "init", map[string]string{"node": "alpha"}); err != nil {
		t.Fatal(err)
	}

	// Two Programs, each its own artifact: the sleeper, and the sleeper with
	// bytes appended. The library is the machine-wide one under the isolated
	// HOME, where Warren looks for it.
	dirs, err := platform.DefaultDirs()
	if err != nil {
		t.Fatal(err)
	}
	lib := &artifact.Store{Dir: dirs.Lib, Mesh: "alpha", State: seed.StateDir}
	body, err := os.ReadFile(sleeper)
	if err != nil {
		t.Fatal(err)
	}
	var objects []any
	for _, name := range []string{"idle-a", "idle-b"} {
		src := filepath.Join(bins, name)
		if err := os.WriteFile(src, append(slices.Clone(body), fmt.Sprintf("\n# %s\n", name)...), 0o700); err != nil {
			t.Fatal(err)
		}
		sum, _, err := lib.PutFile(src)
		if err != nil {
			t.Fatal(err)
		}
		objects = append(objects, map[string]any{"kind": "Program", "metadata": map[string]string{"name": name},
			"spec": map[string]any{"artifact": "sha256:" + sum, "args": []string{"3600"}}})
	}
	if _, err := control(t, sock, http.MethodPost, "apply", map[string]any{"objects": objects}); err != nil {
		t.Fatal(err)
	}

	var last daemon.Status
	testwait.For(t, "both Programs to be running", func() bool {
		raw, err := control(t, sock, http.MethodGet, "status", nil)
		if err != nil || json.Unmarshal(raw, &last) != nil {
			return false
		}
		running := 0
		for _, p := range last.Programs {
			if (p.Name == "idle-a" || p.Name == "idle-b") && p.State == "running" && p.PID > 0 {
				running++
			}
		}
		return running == 2
	})

	// Settle: the start-up writes are done when the files have been the same
	// for settleQuiet. This waits on the condition (an unchanged snapshot),
	// not on a fixed delay.
	allowed := allowedPath(seed.StateDir)
	roots := []string{seed.StateDir, seed.RuntimeDir, dirs.Lib}
	prev, since := takeSnapshot(t, roots...), time.Now()
	testwait.For(t, "the files to settle", func() bool {
		cur := takeSnapshot(t, roots...)
		if len(changes(prev, cur, allowed)) > 0 {
			prev, since = cur, time.Now()
			return false
		}
		return time.Since(since) >= settleQuiet
	})

	before := prev
	startsBefore := process.Starts()
	seen := descendants(t)
	known := map[proc]bool{}
	for p := range seen {
		known[p] = true
	}
	t.Logf("at the start of the window: %d processes below the test, %d files", len(seen), len(before))

	// The window. This is a check that something does not happen, so it is
	// the one place a test waits on the clock.
	appeared := map[proc]string{}
	began := time.Now()
	for time.Since(began) < testwait.Scale(observeWindow) {
		for p, comm := range descendants(t) {
			if !known[p] {
				known[p] = true
				appeared[p] = comm
			}
		}
		time.Sleep(samplePeriod) // testwait:ok observing a quiet window: nothing to wait for but the passage of time
	}
	after := takeSnapshot(t, roots...)

	if got := changes(before, after, allowed); len(got) > maxChangedFiles {
		t.Errorf("%d file(s) changed during idle (budget %d):\n  %s", len(got), maxChangedFiles, strings.Join(got, "\n  "))
	}
	if got := process.Starts() - startsBefore; got > maxSupervisorStarts {
		t.Errorf("the process backend started %d process(es) during idle (budget %d)", got, maxSupervisorStarts)
	}
	if len(appeared) > maxNewProcesses {
		var list []string
		for p, comm := range appeared {
			list = append(list, fmt.Sprintf("%d (%s)", p.pid, comm))
		}
		slices.Sort(list)
		t.Errorf("%d new process(es) below the test during idle (budget %d): %s", len(appeared), maxNewProcesses, strings.Join(list, ", "))
	}
	t.Logf("window %s: %d files compared, %d changed outside logs, %d backend starts, %d new processes",
		observeWindow, len(before), len(changes(before, after, allowed)), process.Starts()-startsBefore, len(appeared))
}

// stopDescendants ends every process still below this test (the Programs,
// which the process backend leaves running when the supervisor stops, and
// their log helpers), so none is left behind. They are this test's own
// children, found by parentage, not by name.
func stopDescendants(t *testing.T) {
	t.Helper()
	for p := range descendants(t) {
		_ = syscall.Kill(p.pid, syscall.SIGKILL)
	}
}
