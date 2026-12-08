//go:build linux

package meshtest

import (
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
)

var (
	binsOnce sync.Once
	binsDir  string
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
		if binsDir, err = os.MkdirTemp("", "devbins"); err != nil {
			binsErr = err
			return
		}
		dir := filepath.Join(binsDir, "bin")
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
	if binsDir != "" {
		os.RemoveAll(filepath.Dir(binsDir))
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

// Two meshes at once, with another process holding the ports a default Warren
// node takes (UDP 7782 for the WireGuard link, TCP 7779 for the TCP link), do
// not collide, and nothing of a scratch node listens on a fixed port or on an
// address other than loopback (except the WireGuard link's UDP socket, which has
// an ephemeral port).
func TestParallelMeshesDoNotCollide(t *testing.T) {
	if testing.Short() {
		t.Skip("builds Warren and runs two meshes; skipped with -short")
	}
	t.Setenv(meshtest.BinEnv, builtBins(t))
	if l, err := net.ListenPacket("udp", ":7782"); err == nil {
		defer l.Close()
	} else {
		t.Logf("cannot hold udp 7782 (the host's own Warren has it?): %v", err)
	}
	if l, err := net.Listen("tcp", ":7779"); err == nil {
		defer l.Close()
	} else {
		t.Logf("cannot hold tcp 7779 (the host's own Warren has it?): %v", err)
	}
	// The group ends when both parallel meshes have, so the held ports are
	// held all that time.
	t.Run("group", func(t *testing.T) {
		for _, name := range []string{"p1", "p2"} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				m := meshtest.New(t, meshtest.Options{Mesh: name})
				root := filepath.Dir(m.Nodes()[0].Dir())
				ls := listenersUnder(t, root)
				if len(ls) == 0 {
					t.Fatal("found no listening socket under the mesh, the check is blind")
				}
				var tcp int
				for _, l := range ls {
					if l.port == 7782 || l.port == 7779 {
						t.Errorf("a node listens on %s %s:%d, a port a default node uses", l.proto, l.ip, l.port)
					}
					if l.proto == "tcp" {
						tcp++
						if l.ip != "127.0.0.1" && l.ip != "::1" {
							t.Errorf("a node listens on tcp %s:%d, not on loopback", l.ip, l.port)
						}
					}
				}
				if tcp != len(m.Nodes()) {
					t.Errorf("%d tcp listeners for %d nodes: %v", tcp, len(m.Nodes()), ls)
				}
			})
		}
	})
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
