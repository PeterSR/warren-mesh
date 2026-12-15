//go:build linux

package meshtest

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/modules"
	"github.com/warren-mesh/warren-mesh/sdk/go/meshtest"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

var (
	binsOnce sync.Once
	binsDir  string // the devbins output, set only once it is built
	binsRoot string // the temporary directory that holds it
	binsErr  error
)

// builtBins builds the set once for the package, by the command the docs give,
// from this checkout.
func builtBins(t *testing.T) string {
	t.Helper()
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

func TestMain(m *testing.M) {
	code := m.Run()
	if binsRoot != "" {
		os.RemoveAll(binsRoot)
	}
	os.Exit(code)
}

// A two node mesh of the real binaries, reached through the public API of
// sdk/go/meshtest the way an outside project would use it.
func TestTwoNodeMesh(t *testing.T) {
	if testing.Short() {
		t.Skip("builds Warren and runs two nodes; skipped with -short")
	}
	t.Setenv(meshtest.BinEnv, builtBins(t))
	m := meshtest.New(t, meshtest.Options{})
	if len(m.Nodes()) != 2 || m.Name() != "m" {
		t.Fatalf("%d nodes, mesh %q", len(m.Nodes()), m.Name())
	}
	a := m.Nodes()[0]
	raw, err := a.StatusJSON()
	if err != nil || !strings.Contains(string(raw), `"active"`) {
		t.Fatalf("status: %v %s", err, raw)
	}
	// The Program named by the preset runs, and the wait helper sees it.
	a.WaitProgram(t, "tcp", "running")
	if _, err := os.Stat(a.Dir()); err != nil {
		t.Fatal(err)
	}
}

// Two meshes at once do not collide with each other or with a default Warren
// node: no scratch process binds 7782 (the WireGuard link's default, which the
// host's own node may hold) or 7779 (the TCP link's), every TCP listener is on
// loopback, and every node has a WireGuard socket on an ephemeral UDP port. The
// test holds no port itself: with the WireGuard config dropped the link would
// either take 7782 or crash-loop, and both show here.
func TestParallelMeshesDoNotCollide(t *testing.T) {
	if testing.Short() {
		t.Skip("builds Warren and runs two meshes; skipped with -short")
	}
	t.Setenv(meshtest.BinEnv, builtBins(t))
	t.Run("group", func(t *testing.T) {
		for _, name := range []string{"p1", "p2"} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				m := meshtest.New(t, meshtest.Options{Mesh: name})
				for _, n := range m.Nodes() {
					n.WaitProgram(t, "wireguard-netstack", "running")
				}
				root := filepath.Dir(m.Nodes()[0].Dir())
				var tcp, udp int
				testwait.For(t, "a WireGuard socket for every node", func() bool {
					tcp, udp = 0, 0
					for _, l := range listenersUnder(t, root) {
						if l.proto == "tcp" {
							tcp++
						} else if l.port != 0 && l.port != 7782 {
							udp++
						}
					}
					return udp >= len(m.Nodes())
				})
				for _, l := range listenersUnder(t, root) {
					if l.port == 7782 || l.port == 7779 {
						t.Errorf("a node listens on %s %s:%d, a port a default node uses", l.proto, l.ip, l.port)
					}
					if l.proto == "tcp" && l.ip != "127.0.0.1" && l.ip != "::1" {
						t.Errorf("a node listens on tcp %s:%d, not on loopback", l.ip, l.port)
					}
				}
				if tcp != len(m.Nodes()) {
					t.Errorf("%d tcp listeners for %d nodes", tcp, len(m.Nodes()))
				}
			})
		}
	})
}

// When the test that made a mesh ends, nothing of it is left: the scratch root
// is gone and no process runs from under it.
func TestCleanupRemovesTheRoot(t *testing.T) {
	if testing.Short() {
		t.Skip("builds Warren and runs a mesh; skipped with -short")
	}
	t.Setenv(meshtest.BinEnv, builtBins(t))
	var root string
	t.Run("mesh", func(t *testing.T) {
		m := meshtest.New(t, meshtest.Options{Nodes: 1})
		root = filepath.Dir(m.Nodes()[0].Dir())
		if len(processesUnder(root)) == 0 {
			t.Fatal("no process runs from under the mesh, the check is blind")
		}
	})
	if _, err := os.Stat(root); err == nil {
		t.Errorf("%s is still there", root)
	}
	if ps := processesUnder(root); len(ps) > 0 {
		t.Errorf("processes still run from under %s: %v", root, ps)
	}
}

// A bare name runs the node's own program: an Extra binary by its name, and
// warren as the copy from the set, never the one installed on the host.
func TestNodeCommandUsesTheNodesPath(t *testing.T) {
	if testing.Short() {
		t.Skip("builds Warren and runs a node; skipped with -short")
	}
	bins := builtBins(t)
	t.Setenv(meshtest.BinEnv, bins)
	// A decoy warren on the test's own PATH, ahead of everything.
	decoy := t.TempDir()
	if err := os.WriteFile(filepath.Join(decoy, "warren"), []byte("#!/bin/sh\necho the-hosts-warren\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	// A program only the test's PATH has: the node's PATH that New builds keeps
	// the test's PATH behind the artifacts.
	if err := os.WriteFile(filepath.Join(decoy, "hostonly"), []byte("#!/bin/sh\necho hostonly ran\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", decoy+string(os.PathListSeparator)+os.Getenv("PATH"))
	extra := filepath.Join(t.TempDir(), "myprog")
	if err := os.WriteFile(extra, []byte("#!/bin/sh\necho myprog ran\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	m := meshtest.New(t, meshtest.Options{Nodes: 1, Extra: []string{extra}})
	n := m.Nodes()[0]
	if out, err := n.Run(nil, "myprog"); err != nil || strings.TrimSpace(out) != "myprog ran" {
		t.Errorf("myprog: %q %v", out, err)
	}
	if out, err := n.Run(nil, "hostonly"); err != nil || strings.TrimSpace(out) != "hostonly ran" {
		t.Errorf("a name only on the test's PATH: %q %v", out, err)
	}
	// A name that appears on the test's PATH after New is not on the node's.
	late := t.TempDir()
	if err := os.WriteFile(filepath.Join(late, "latecomer"), []byte("#!/bin/sh\necho late\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", late+string(os.PathListSeparator)+os.Getenv("PATH"))
	if out, err := n.Run(nil, "latecomer"); err == nil {
		t.Errorf("a name added to the test's PATH after New ran on the node: %q", out)
	}
	raw, err := os.ReadFile(filepath.Join(bins, meshtest.StampFile))
	if err != nil {
		t.Fatal(err)
	}
	var st struct{ Version string }
	if err := json.Unmarshal(raw, &st); err != nil {
		t.Fatal(err)
	}
	out, err := n.Run(nil, "warren", "version")
	if err != nil || strings.TrimSpace(out) != st.Version || strings.Contains(out, "the-hosts-warren") {
		t.Errorf("warren version: %q %v, want %q from the set", out, err, st.Version)
	}
	// Command is the longer form: the same lookup, the caller starts it.
	cmd := n.Command(context.Background(), "warren", "version")
	if o, err := cmd.Output(); err != nil || strings.TrimSpace(string(o)) != st.Version {
		t.Errorf("Command: %q %v", o, err)
	}
}

// The code on the docs page is the compiled example.
func TestDocsCarryTheExample(t *testing.T) {
	root, err := modules.RepoRoot()
	if err != nil {
		t.Fatal(err)
	}
	src, err := os.ReadFile(filepath.Join(root, "sdk", "go", "meshtest", "example_test.go"))
	if err != nil {
		t.Fatal(err)
	}
	_, rest, ok := strings.Cut(string(src), "// begin example\n")
	body, _, ok2 := strings.Cut(rest, "\t// end example")
	if !ok || !ok2 {
		t.Fatal("no markers in example_test.go")
	}
	var lines []string
	for _, l := range strings.Split(strings.TrimRight(body, "\n"), "\n") {
		lines = append(lines, strings.TrimPrefix(l, "\t"))
	}
	want := "func TestRelayOnTwoNodes(t *testing.T) {\n\t" + strings.Join(lines, "\n\t") + "\n}"
	page, err := os.ReadFile(filepath.Join(root, "docs", "testing-with-warren.md"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(page), strings.ReplaceAll(want, "\n\t\n", "\n\n")) {
		t.Fatalf("docs/testing-with-warren.md does not carry the example of sdk/go/meshtest/example_test.go:\n%s", want)
	}
}

// The longest mesh name Warren takes works under a long TMPDIR, because the
// scratch root falls back to /tmp when the name does not fit under it.
func TestLongMeshNameUnderALongTmpdir(t *testing.T) {
	if testing.Short() {
		t.Skip("builds Warren and runs a node; skipped with -short")
	}
	t.Setenv(meshtest.BinEnv, builtBins(t))
	long := filepath.Join(t.TempDir(), strings.Repeat("d", 40))
	if err := os.MkdirAll(long, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", long)
	m := meshtest.New(t, meshtest.Options{Nodes: 1, Mesh: "abcdefghijklmnop"})
	if m.Name() != "abcdefghijklmnop" {
		t.Fatal(m.Name())
	}
}

type listener struct {
	proto, ip string
	port      int
}

// listenersUnder lists the listening TCP sockets and the bound UDP sockets of
// the processes that run from under root.
func listenersUnder(t *testing.T, root string) []listener {
	t.Helper()
	if r, err := filepath.EvalSymlinks(root); err == nil {
		root = r
	}
	byInode := map[string]listener{}
	for _, f := range []struct{ file, proto string }{{"tcp", "tcp"}, {"tcp6", "tcp"}, {"udp", "udp"}, {"udp6", "udp"}} {
		raw, err := os.ReadFile("/proc/net/" + f.file)
		if err != nil {
			continue
		}
		for _, line := range strings.Split(string(raw), "\n")[1:] {
			c := strings.Fields(line)
			if len(c) < 10 || (f.proto == "tcp" && c[3] != "0A") {
				continue
			}
			addr, port, ok := strings.Cut(c[1], ":")
			p, err := strconv.ParseUint(port, 16, 16)
			if !ok || err != nil {
				continue
			}
			byInode[c[9]] = listener{proto: f.proto, ip: hexIP(addr), port: int(p)}
		}
	}
	var out []listener
	pids, _ := os.ReadDir("/proc")
	for _, e := range pids {
		if _, err := strconv.Atoi(e.Name()); err != nil {
			continue
		}
		exe, err := os.Readlink(filepath.Join("/proc", e.Name(), "exe"))
		if err != nil || !strings.HasPrefix(exe, root+string(filepath.Separator)) {
			continue
		}
		fds, _ := os.ReadDir(filepath.Join("/proc", e.Name(), "fd"))
		for _, fd := range fds {
			link, err := os.Readlink(filepath.Join("/proc", e.Name(), "fd", fd.Name()))
			if err != nil || !strings.HasPrefix(link, "socket:[") {
				continue
			}
			if l, ok := byInode[strings.TrimSuffix(strings.TrimPrefix(link, "socket:["), "]")]; ok {
				out = append(out, l)
			}
		}
	}
	return out
}

// hexIP reads an address of /proc/net/tcp: four bytes, or sixteen in words,
// each word least significant byte first.
func hexIP(h string) string {
	b := make([]byte, len(h)/2)
	for i := range b {
		v, _ := strconv.ParseUint(h[2*i:2*i+2], 16, 8)
		b[i] = byte(v)
	}
	ip := make(net.IP, len(b))
	for w := 0; w+4 <= len(b); w += 4 {
		ip[w], ip[w+1], ip[w+2], ip[w+3] = b[w+3], b[w+2], b[w+1], b[w]
	}
	return ip.String()
}

// processesUnder lists the processes that run from under root.
func processesUnder(root string) []string {
	if r, err := filepath.EvalSymlinks(root); err == nil {
		root = r
	}
	var out []string
	pids, _ := os.ReadDir("/proc")
	for _, e := range pids {
		if _, err := strconv.Atoi(e.Name()); err != nil {
			continue
		}
		if exe, err := os.Readlink(filepath.Join("/proc", e.Name(), "exe")); err == nil && strings.HasPrefix(exe, root+string(filepath.Separator)) {
			out = append(out, e.Name()+" "+exe)
		}
	}
	return out
}
