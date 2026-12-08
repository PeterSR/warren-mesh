package warrentest

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

// Options say what NewMesh builds. The zero value is two nodes in a mesh
// named "m".
type Options struct {
	// Nodes is the number of nodes, named a, b, c and so on. Default 2.
	Nodes int
	// Mesh is the mesh name. Default "m".
	Mesh string
	// Extra are paths of further binaries (the program under test, say) put
	// in the artifacts directory beside Warren's, which is on every node's
	// PATH and is what the preset and the nodes install from.
	Extra []string
}

// Mesh is a running mesh of real Warren nodes on this host.
type Mesh struct {
	// Name is the mesh name.
	Name string
	// Nodes are the nodes, the founder first.
	Nodes []*Node
	// Artifacts is the directory of the nodes' binaries: Warren's, Options.Extra,
	// and a systemctl that does nothing (the boot entry runs it).
	Artifacts string

	t       testing.TB
	ctx     context.Context
	root    string
	warren  string
	key     string
	trust   string
	preset  string
	started []*proc
}

// Node is one node of a Mesh.
type Node struct {
	// Name is the node name.
	Name string

	m    *Mesh
	root string
	env  []string
	port int
}

// Status is the part of `warren status -o json` the package reads.
type Status struct {
	State    string
	Members  int
	Peers    []Peer
	Links    map[string]Link
	Programs []Program
}

// Peer is a peer of a node.
type Peer struct{ Up bool }

// Link is a link of a node.
type Link struct{ Up bool }

// Program is a program a node runs.
type Program struct{ Name, State string }

// Program returns the state of the named program, "" if the node has none.
func (s Status) Program(name string) string {
	for _, p := range s.Programs {
		if p.Name == name {
			return p.State
		}
	}
	return ""
}

// NewMesh installs and starts the nodes and returns when every node is active
// and sees the others. The test skips (or fails) as Bins does when there are
// no binaries, and skips off Linux. Everything NewMesh started is stopped,
// and its directories removed, when the test ends.
func NewMesh(t testing.TB, opts Options) *Mesh {
	t.Helper()
	dir := Bins(t)
	if runtime.GOOS != "linux" {
		t.Skip("NewMesh starts the exec supervisor by hand, which it does on Linux only")
	}
	if opts.Nodes == 0 {
		opts.Nodes = 2
	}
	if opts.Nodes < 1 || opts.Nodes > 20 {
		t.Fatalf("warrentest: %d nodes", opts.Nodes)
	}
	if opts.Mesh == "" {
		opts.Mesh = "m"
	}
	root, err := os.MkdirTemp("", "wt")
	if err != nil {
		t.Fatal(err)
	}
	if len(root) > 30 {
		// A runtime directory whose sockets would not fit a unix socket path
		// is refused, and a long $TMPDIR makes one.
		os.Remove(root)
		if root, err = os.MkdirTemp("/tmp", "wt"); err != nil { // tmp:ok a short path for unix sockets, the limit is 107 bytes
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	m := &Mesh{Name: opts.Mesh, t: t, ctx: ctx, root: root, Artifacts: filepath.Join(root, "bin")}
	t.Cleanup(func() {
		if t.Failed() {
			m.dumpLogs()
		}
		cancel()
		m.stop()
		killUnder(root)
		os.RemoveAll(root)
	})
	m.assemble(dir, opts.Extra)

	m.warren = filepath.Join(m.Artifacts, "warren")
	m.key = filepath.Join(root, "preset.key")
	out := m.run(exec.CommandContext(ctx, m.warren, "preset", "keygen", "--out", m.key), "keygen")
	mt := regexp.MustCompile(`(?m)^trust key:\s+(\S+)`).FindStringSubmatch(out)
	if mt == nil {
		t.Fatalf("warrentest: no trust key in %q", out)
	}
	m.trust = mt[1]
	m.preset = filepath.Join(root, "preset.yaml")
	m.run(exec.CommandContext(ctx, m.warren, "preset", "build", "--name", "linux-exec", "--platform", runtime.GOOS+"/"+runtime.GOARCH,
		"--artifacts", m.Artifacts, "--key", m.key, "--out", m.preset), "preset build")

	for i := 0; i < opts.Nodes; i++ {
		m.Nodes = append(m.Nodes, m.newNode(string(rune('a'+i))))
	}
	founder := m.Nodes[0]
	founder.install(nil)
	founder.WaitStatus(func(s Status) bool { return s.State == "active" && s.Links["tcp"].Up })
	for _, n := range m.Nodes[1:] {
		invite := filepath.Join(founder.root, n.Name+".invite")
		founder.must("mesh", "invite", "--mesh", m.Name, "--node", n.Name, "--out", invite)
		n.install([]string{"--join-file", invite})
	}
	want := len(m.Nodes)
	for _, n := range m.Nodes {
		n.WaitStatus(func(s Status) bool {
			if s.State != "active" || s.Members != want || len(s.Peers) == 0 {
				return false
			}
			for _, p := range s.Peers {
				if !p.Up {
					return false
				}
			}
			return true
		})
	}
	return m
}

// assemble fills the artifacts directory: every file of dir (a link where
// the file system allows, else a copy), the extras, and a harmless systemctl.
func (m *Mesh) assemble(dir string, extra []string) {
	t := m.t
	t.Helper()
	if err := os.Mkdir(m.Artifacts, 0o700); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.Type().IsRegular() {
			place(t, filepath.Join(dir, e.Name()), filepath.Join(m.Artifacts, e.Name()))
		}
	}
	for _, p := range extra {
		place(t, p, filepath.Join(m.Artifacts, filepath.Base(p)))
	}
	truePath, err := exec.LookPath("true")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(truePath, filepath.Join(m.Artifacts, "systemctl")); err != nil {
		t.Fatal(err)
	}
}

func place(t testing.TB, from, to string) {
	t.Helper()
	if _, err := os.Lstat(to); err == nil {
		os.Remove(to)
	}
	if os.Link(from, to) == nil {
		return
	}
	src, err := os.Open(from)
	if err != nil {
		t.Fatalf("warrentest: %v", err)
	}
	defer src.Close()
	dst, err := os.OpenFile(to, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o755) // fsutil:ok a test helper copying into a scratch directory it owns
	if err != nil {
		t.Fatalf("warrentest: %v", err)
	}
	if _, err := io.Copy(dst, src); err != nil {
		dst.Close()
		t.Fatalf("warrentest: %v", err)
	}
	if err := dst.Close(); err != nil {
		t.Fatalf("warrentest: %v", err)
	}
}

func (m *Mesh) newNode(name string) *Node {
	m.t.Helper()
	n := &Node{Name: name, m: m, root: filepath.Join(m.root, name), port: freePort(m.t)}
	for _, d := range []string{"home", "s", "r", "l", "data"} {
		if err := os.MkdirAll(filepath.Join(n.root, d), 0o700); err != nil {
			m.t.Fatal(err)
		}
	}
	n.env = []string{"PATH=" + m.Artifacts + string(os.PathListSeparator) + os.Getenv("PATH"),
		"HOME=" + filepath.Join(n.root, "home"), "XDG_CONFIG_HOME=" + filepath.Join(n.root, "home", "c"),
		"WARREN_STATE_DIR=" + filepath.Join(n.root, "s"), "WARREN_RUNTIME_DIR=" + filepath.Join(n.root, "r"),
		"WARREN_LIB_DIR=" + filepath.Join(n.root, "l"), "TMPDIR=" + n.root}
	return n
}

// Dir is the node's own scratch directory, removed with the mesh.
func (n *Node) Dir() string { return n.root }

// Env is the environment every command of the node runs in: its own HOME,
// XDG_CONFIG_HOME and WARREN_* directories, and PATH led by the artifacts
// directory. XDG_RUNTIME_DIR is not set, so a program that uses it on a host
// that has several nodes should be given one per node through Run.
func (n *Node) Env() []string { return append([]string(nil), n.env...) }

// Warren runs the warren CLI with the node's environment and returns its
// combined output.
func (n *Node) Warren(args ...string) (string, error) {
	return n.Run(nil, n.m.warren, args...)
}

// Run runs prog (a path, or a name found on the node's PATH) with the node's
// environment plus extraEnv.
func (n *Node) Run(extraEnv []string, prog string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(n.m.ctx, 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, prog, args...)
	cmd.Env = append(n.Env(), extraEnv...)
	cmd.Stdin = strings.NewReader("")
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func (n *Node) must(args ...string) string {
	n.m.t.Helper()
	out, err := n.Warren(args...)
	if err != nil {
		n.m.t.Fatalf("warrentest: node %s: warren %v: %v\n%s", n.Name, args, err, out)
	}
	return out
}

// Apply writes the manifest to a file and runs `warren apply` on it.
func (n *Node) Apply(manifest string) error {
	path := filepath.Join(n.root, fmt.Sprintf("apply-%d.yaml", time.Now().UnixNano()))
	if err := os.WriteFile(path, []byte(manifest), 0o600); err != nil {
		return err
	}
	if out, err := n.Warren("apply", "--mesh", n.m.Name, "-f", path); err != nil {
		return fmt.Errorf("warren apply: %v\n%s", err, out)
	}
	return nil
}

// StatusJSON is the output of `warren status -o json`.
func (n *Node) StatusJSON() ([]byte, error) {
	out, err := n.Warren("status", "--mesh", n.m.Name, "-o", "json")
	return []byte(out), err
}

// WaitStatus polls the node's status until cond holds, and fails the test
// after 90 seconds. It returns the status that satisfied cond.
func (n *Node) WaitStatus(cond func(Status) bool) Status {
	n.m.t.Helper()
	var last Status
	Eventually(n.m.t, "node "+n.Name+" to reach the wanted status", func() bool {
		raw, err := n.StatusJSON()
		if err != nil {
			return false
		}
		last = Status{}
		return json.Unmarshal(raw, &last) == nil && cond(last)
	})
	return last
}

// Logs is the tail of a program's log on the node, for a failure message.
func (n *Node) Logs(program string) string {
	out, _ := n.Warren("logs", program, "--mesh", n.m.Name, "--tail", "20")
	return out
}

// Eventually polls ok every 250 ms and fails the test after 90 seconds.
func Eventually(t testing.TB, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("warrentest: timed out waiting for %s", what)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// preset signs a copy of the preset whose TCP link advertises this node's own
// loopback port.
func (n *Node) presetFile() string {
	m := n.m
	m.t.Helper()
	raw, err := os.ReadFile(m.preset)
	if err != nil {
		m.t.Fatal(err)
	}
	re := regexp.MustCompile(`(?m)(name: tcp\nspec:\n)(  artifact: )`)
	if !re.Match(raw) {
		m.t.Fatal("warrentest: the preset's tcp Program is not where the package expects it")
	}
	out := re.ReplaceAll(raw, []byte(fmt.Sprintf("${1}  args: [\"--advertise\", \"127.0.0.1:%d\"]\n${2}", n.port)))
	path := filepath.Join(n.root, "preset.yaml")
	if err := os.WriteFile(path, out, 0o600); err != nil {
		m.t.Fatal(err)
	}
	m.run(exec.CommandContext(m.ctx, m.warren, "preset", "build", "--key", m.key, path), "sign the preset")
	return path
}

// install starts the node's supervisor and runs warren node install, with
// extra flags (the join file of a joiner).
func (n *Node) install(extra []string) {
	m := n.m
	m.t.Helper()
	n.startSupervisor()
	shared := filepath.Join(n.root, "tcp.yaml")
	if err := os.WriteFile(shared, []byte(fmt.Sprintf("port: %d\n", n.port)), 0o600); err != nil {
		m.t.Fatal(err)
	}
	args := append([]string{"node", "install", "--mesh", m.Name, "--node", n.Name, "--preset", n.presetFile(), "--artifacts", m.Artifacts,
		"--trust-key", m.trust, "--link-shared", "tcp=" + shared}, extra...)
	n.must(args...)
}

func (m *Mesh) run(cmd *exec.Cmd, what string) string {
	m.t.Helper()
	out, err := cmd.CombinedOutput()
	if err != nil {
		m.t.Fatalf("warrentest: %s: %v\n%s", what, err, out)
	}
	return string(out)
}

func freePort(t testing.TB) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("warrentest: %v", err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// proc is a supervisor the mesh started.
type proc struct {
	started chan *exec.Cmd // receives the command once it runs
	stopped chan struct{}  // closed when the command has exited, or never ran
	state   string
}

// startSupervisor does what the node's boot entry would: once install has
// written the seed, run the supervisor it names. Install waits for it.
func (n *Node) startSupervisor() {
	m := n.m
	m.t.Helper()
	state := filepath.Join(n.root, "s", m.Name)
	log, err := os.Create(filepath.Join(n.root, "supervisor.log"))
	if err != nil {
		m.t.Fatal(err)
	}
	p := &proc{started: make(chan *exec.Cmd, 1), stopped: make(chan struct{}), state: state}
	m.started = append(m.started, p)
	go func() {
		defer close(p.stopped)
		defer log.Close()
		for m.ctx.Err() == nil {
			seed, err := supervisor.ReadSeed(supervisor.SeedPath(state))
			if err != nil {
				time.Sleep(20 * time.Millisecond)
				continue
			}
			cmd := exec.Command(seed.Supervisor.Path, "run", "--mesh", m.Name, "--seed", supervisor.SeedPath(state))
			cmd.Env = n.env
			cmd.Stdout, cmd.Stderr = log, log
			cmd.SysProcAttr = supervisorAttr()
			if err := cmd.Start(); err != nil {
				fmt.Fprintln(log, "start:", err)
				return
			}
			p.started <- cmd
			_ = cmd.Wait()
			return
		}
	}()
}

// stop ends every supervisor the mesh started: asked to stop, then terminated
// and, after 20 seconds, killed with its process group.
func (m *Mesh) stop() {
	for _, p := range m.started {
		m.stopOne(p)
	}
}

func (m *Mesh) stopOne(p *proc) {
	select {
	case cmd := <-p.started:
		if seed, err := supervisor.ReadSeed(supervisor.SeedPath(p.state)); err == nil {
			c := supervisor.NewClient(filepath.Join(seed.RuntimeDir, "lifecycle.sock"))
			c.Token = seed.Token
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = c.Do(ctx, http.MethodPost, "stop", nil, nil)
			cancel()
			c.Close()
		}
		terminate(cmd.Process)
		select {
		case <-p.stopped:
		case <-time.After(20 * time.Second):
			killGroup(cmd.Process)
		}
	default:
	}
}

func (m *Mesh) dumpLogs() {
	for _, n := range m.Nodes {
		if raw, err := os.ReadFile(filepath.Join(n.root, "supervisor.log")); err == nil {
			if len(raw) > 4000 {
				raw = raw[len(raw)-4000:]
			}
			m.t.Logf("warrentest: node %s supervisor.log:\n%s", n.Name, raw)
		}
	}
}
