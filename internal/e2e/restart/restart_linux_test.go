//go:build linux

// Package restart_test measures what a Warren restart costs a long-lived
// stream: a caller that keeps one stream open with client.Redial, a service
// on another node, and a restart of either node's Warren.
package restart_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/modules"
	"github.com/warren-mesh/warren-mesh/sdk/go/client"
	"github.com/warren-mesh/warren-mesh/sdk/go/meshtest"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

var (
	binsOnce sync.Once
	binsDir  string // the devbins output, set only once it is built
	binsRoot string // the temporary directory that holds it
	binsErr  error
)

// builtBins builds the binaries once for the package from this checkout, or
// takes the directory WARREN_TEST_BIN names.
func builtBins(t *testing.T) string {
	t.Helper()
	if d := os.Getenv(meshtest.BinEnv); d != "" {
		return d
	}
	binsOnce.Do(func() {
		root, err := modules.RepoRoot()
		if err != nil {
			binsErr = err
			return
		}
		if binsRoot, err = os.MkdirTemp("", "devbins"); err != nil {
			binsErr = err
			return
		}
		dir := filepath.Join(binsRoot, "bin")
		cmd := exec.Command("go", "run", "./scripts/devbins", "-o", dir)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			binsErr = fmt.Errorf("go run ./scripts/devbins: %v\n%s", err, out)
			return
		}
		binsDir = dir
	})
	if binsErr != nil {
		t.Fatal(binsErr)
	}
	return binsDir
}

// The test binary is also the two Programs of the mesh: the manifest points
// a Program at it with a first argument that TestMain answers.
func TestMain(m *testing.M) {
	if len(os.Args) > 2 && os.Args[1] == "restart-helper" {
		helper(os.Args[2], os.Args[3:])
		return
	}
	code := m.Run()
	if binsRoot != "" {
		os.RemoveAll(binsRoot)
	}
	os.Exit(code)
}

// helper runs one Program: "echo" answers every line of a stream with itself;
// "caller" keeps a stream to the echo service with Redial and logs, to the
// file in its first argument, when a stream is working and when it ends.
func helper(role string, args []string) {
	c, err := client.New("")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	ctx := context.Background()
	go func() { _ = c.Present(ctx, nil) }()
	switch role {
	case "echo":
		_ = c.Listen(ctx, func(s *client.Stream) {
			defer s.Close()
			_, _ = io.Copy(s, s)
		})
	case "caller":
		log, err := os.OpenFile(args[0], os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		_ = c.Redial(ctx, "echo@"+args[1], "echo/1", func(conn net.Conn) error {
			// A stream counts as working when a line goes there and back.
			if _, err := io.WriteString(conn, "ping\n"); err != nil {
				return err
			}
			if _, err := bufio.NewReader(conn).ReadString('\n'); err != nil {
				return err
			}
			fmt.Fprintf(log, "up %d\n", time.Now().UnixNano())
			_, _ = io.Copy(io.Discard, conn)
			fmt.Fprintf(log, "down %d\n", time.Now().UnixNano())
			return nil
		})
	}
}

func manifest(role string, extra ...string) string {
	args := append([]string{"restart-helper", role}, extra...)
	var quoted []string
	for _, a := range args {
		quoted = append(quoted, strconv.Quote(a))
	}
	svc := `allow: ["caller@*"]`
	reach := ""
	if role == "caller" {
		svc = `allow: []`
		reach = `reach: ["echo@*"]`
	}
	return fmt.Sprintf(`apiVersion: warren/v1
kind: Program
metadata: {name: %[1]s}
spec:
  path: %[2]s
  args: [%[3]s]
---
apiVersion: warren/v1
kind: Service
metadata: {name: %[1]s}
spec:
  program: %[1]s
  protocols: [echo/1]
  %[4]s
  %[5]s
`, role, os.Args[0], strings.Join(quoted, ", "), svc, reach)
}

// warrenPID finds the node's running Warren: a "node run" process whose
// executable is under the node's directory.
func warrenPID(n *meshtest.Node) int {
	entries, _ := os.ReadDir("/proc")
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		exe, err := os.Readlink("/proc/" + e.Name() + "/exe")
		if err != nil || !strings.HasPrefix(exe, n.Dir()+"/") {
			continue
		}
		raw, _ := os.ReadFile("/proc/" + e.Name() + "/cmdline")
		if strings.Contains(string(raw), "node\x00run") {
			return pid
		}
	}
	return 0
}

type event struct {
	kind string
	at   time.Time
}

func readLog(path string) []event {
	raw, _ := os.ReadFile(path)
	var out []event
	for _, l := range strings.Split(string(raw), "\n") {
		f := strings.Fields(l)
		// A nanosecond timestamp is 19 digits: a shorter one is a line
		// that was read while it was being written.
		if len(f) != 2 || len(f[1]) != 19 {
			continue
		}
		ns, err := strconv.ParseInt(f[1], 10, 64)
		if err != nil {
			continue
		}
		out = append(out, event{f[0], time.Unix(0, ns)})
	}
	return out
}

// restartBound is how long a restart may take before the test calls it a
// regression.
const restartBound = 5 * time.Second

// restartGap restarts the Warren of mesh node idx while the caller on node
// a holds a stream to echo on node b, and returns when the signal went out,
// when the stream broke and when it worked again.
func restartGap(t *testing.T, m *meshtest.Mesh, logPath string, idx int) (signalled, down, up time.Time) {
	t.Helper()
	// The age wait is a poll on the clock, as a session age is not observable
	// from here. A peer session that has lived longer than redialAfter (5 s,
	// internal/mesh) is redialled at once when it ends; a younger one backs
	// off, and a stream that has held less than 10 s (client.Redial's rule)
	// is redialled with a backoff too: neither is the restart of a node and
	// a stream that have been up for a while.
	log := readLog(logPath)
	upSince := log[len(log)-1].at
	testwait.For(t, "the stream and the peer sessions to be old enough", func() bool { return time.Since(upSince) > 11*time.Second })
	before := len(readLog(logPath))
	n := m.Nodes()[idx]
	pid := warrenPID(n)
	if pid == 0 {
		t.Fatalf("no Warren process of node %s", n.Name())
	}
	signalled = time.Now()
	if err := syscall.Kill(pid, syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	var ev []event
	// The bound only catches a gross regression (a stream that does not come
	// back, or a backoff that has grown far past the fast phase): a restart
	// took 0.3 to 0.5 s when this was measured and 1.2 to 3 s before it was
	// shortened, so a slower Redial or Present can still pass. Do not tighten
	// it; the schedules are pinned by unit tests.
	testwait.ForUpTo(t, restartBound, "the stream to break and work again", func() bool {
		ev = readLog(logPath)
		return len(ev) >= before+2 && ev[len(ev)-1].kind == "up"
	})
	return signalled, ev[before].at, ev[len(ev)-1].at
}

func TestRedialAfterRestart(t *testing.T) {
	if testing.Short() {
		t.Skip("builds Warren and runs two nodes; skipped with -short")
	}
	t.Setenv(meshtest.BinEnv, builtBins(t))
	m := meshtest.New(t, meshtest.Options{})
	a, b := m.Nodes()[0], m.Nodes()[1]
	logPath := filepath.Join(a.Dir(), "caller.log")
	if err := b.Apply(manifest("echo")); err != nil {
		t.Fatal(err)
	}
	if err := a.Apply(manifest("caller", logPath, b.Name())); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "a working stream", func() bool { return len(readLog(logPath)) >= 1 })
	for _, c := range []struct {
		name string
		idx  int
	}{{"callee", 1}, {"caller", 0}, {"callee", 1}} {
		sig, down, up := restartGap(t, m, logPath, c.idx)
		t.Logf("restart of the %s: stream broke after %v, worked again %v later, %v in all", c.name,
			down.Sub(sig).Round(time.Millisecond), up.Sub(down).Round(time.Millisecond), up.Sub(sig).Round(time.Millisecond))
	}
}
