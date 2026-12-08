package meshtest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// Options say what New builds. The zero value is two nodes in a mesh named
// "m".
type Options struct {
	// Nodes is the number of nodes, named a, b, c and so on. Default 2, at
	// most 20.
	Nodes int
	// Mesh is the mesh name. Default "m". A long name may not fit the socket
	// path limit of the host's temporary directory, which New reports.
	Mesh string
	// Extra are paths of further binaries (the program under test, say) put in
	// the artifacts directory beside Warren's, which is on every node's PATH
	// and is what the preset and the nodes install from. A file whose name is
	// one of Warren's is refused.
	Extra []string
}

// Mesh is a running mesh of real Warren nodes on this host.
type Mesh struct {
	name      string
	nodes     []*Node
	artifacts string
	root      string
	warren    string
	key       string
	trust     string
	preset    string
	ctx       context.Context // ends when the test's cleanup starts

	mu      sync.Mutex
	started []*proc
}

// Name is the mesh name.
func (m *Mesh) Name() string { return m.name }

// Nodes are the nodes, the founder first.
func (m *Mesh) Nodes() []*Node { return append([]*Node(nil), m.nodes...) }

// Artifacts is the directory of the nodes' binaries: Warren's, Options.Extra,
// and a systemctl that does nothing (the boot entry runs it).
func (m *Mesh) Artifacts() string { return m.artifacts }

// Node is one node of a Mesh.
type Node struct {
	name string
	m    *Mesh
	dir  string
	run  string // the node's runtime directory
	env  []string
}

// status is the part of `warren status -o json` that New waits on.
type status struct {
	State   string
	Members int
	Peers   []struct{ Up bool }
	Links   map[string]struct{ Up bool }
	Prog    []struct{ Name, State string } `json:"programs"`
}

// programIs reports whether the status shows the program in the state.
func (s status) programIs(name, state string) bool { return s.program(name) == state }

func (s status) program(name string) string {
	for _, p := range s.Prog {
		if p.Name == name {
			return p.State
		}
	}
	return ""
}

// New installs and starts the nodes and returns when every node is active and
// sees the others. The test skips (or fails) as Bins does when there are no
// binaries, and skips off Linux. Everything New started is stopped, and its
// directories removed, when the test ends; if the test binary dies first, the
// next New sweeps what was left (see the package doc).
func New(t testing.TB, opts Options) *Mesh {
	t.Helper()
	dir := Bins(t)
	if runtime.GOOS != "linux" {
		t.Skip("meshtest.New starts the exec supervisor by hand, which it does on Linux only")
	}
	if opts.Nodes == 0 {
		opts.Nodes = 2
	}
	if opts.Nodes < 1 || opts.Nodes > 20 {
		t.Fatalf("meshtest: %d nodes", opts.Nodes)
	}
	if opts.Mesh == "" {
		opts.Mesh = "m"
	}
	root, lock := newRoot(t, opts.Mesh)
	ctx, cancel := context.WithCancel(context.Background())
	m := &Mesh{name: opts.Mesh, root: root, artifacts: filepath.Join(root, "bin"), ctx: ctx}
	t.Cleanup(func() {
		if t.Failed() {
			m.dumpLogs(t)
		}
		cancel()
		m.stop()
		removeRoot(root)
		lock.Close() // the root is gone, and the owner with it
	})
	if err := m.assemble(dir, opts.Extra); err != nil {
		t.Fatalf("meshtest: %v", err)
	}

	setup := scratchEnv(filepath.Join(root, "setup"), m.artifacts)
	cmdCtx := t.Context()
	m.warren = filepath.Join(m.artifacts, "warren")
	m.key = filepath.Join(root, "preset.key")
	out := runSetup(t, cmdCtx, setup, "keygen", m.warren, "preset", "keygen", "--out", m.key)
	mt := regexp.MustCompile(`(?m)^trust key:\s+(\S+)`).FindStringSubmatch(out)
	if mt == nil {
		t.Fatalf("meshtest: no trust key in %q", out)
	}
	m.trust = mt[1]
	m.preset = filepath.Join(root, "preset.yaml")
	runSetup(t, cmdCtx, setup, "preset build", m.warren, "preset", "build", "--name", "linux-exec", "--platform", runtime.GOOS+"/"+runtime.GOARCH,
		"--artifacts", m.artifacts, "--key", m.key, "--out", m.preset)

	for i := 0; i < opts.Nodes; i++ {
		m.nodes = append(m.nodes, m.newNode(t, string(rune('a'+i))))
	}
	founder := m.nodes[0]
	founder.install(t, nil)
	founder.wait(t, "the founder to be active", func(s status) bool { return s.State == "active" && s.Links["tcp"].Up })
	for _, n := range m.nodes[1:] {
		invite := filepath.Join(founder.dir, n.name+".invite")
		founder.must(t, "mesh", "invite", "--mesh", m.name, "--node", n.name, "--out", invite)
		n.install(t, []string{"--join-file", invite})
	}
	want := len(m.nodes)
	for _, n := range m.nodes {
		n.wait(t, "to see the other nodes", func(s status) bool {
			if s.State != "active" || s.Members != want || (want > 1 && len(s.Peers) == 0) {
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

func runSetup(t testing.TB, ctx context.Context, env []string, what, prog string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(ctx, prog, args...)
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("meshtest: %s: %v\n%s", what, err, out)
	}
	return string(out)
}

// assemble fills the artifacts directory with copies of every file of dir, the
// extras, and a harmless systemctl.
func (m *Mesh) assemble(dir string, extra []string) error {
	if err := os.Mkdir(m.artifacts, 0o700); err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.Type().IsRegular() && e.Name() != StampFile {
			if err := copyFile(filepath.Join(dir, e.Name()), filepath.Join(m.artifacts, e.Name())); err != nil {
				return err
			}
		}
	}
	for _, p := range extra {
		to := filepath.Join(m.artifacts, filepath.Base(p))
		if _, err := os.Lstat(to); err == nil {
			return fmt.Errorf("Options.Extra %s would replace %s, which is already among the binaries", p, filepath.Base(p))
		}
		if err := copyFile(p, to); err != nil {
			return err
		}
	}
	truePath, err := exec.LookPath("true")
	if err != nil {
		return err
	}
	return os.Symlink(truePath, filepath.Join(m.artifacts, "systemctl"))
}

// copyFile copies, and does not link: the scratch binaries must not share
// inodes with the caller's directory.
func copyFile(from, to string) error {
	src, err := os.Open(from)
	if err != nil {
		return err
	}
	defer src.Close()
	dst, err := os.OpenFile(to, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o755) // fsutil:ok a test helper copying into a scratch directory it owns
	if err != nil {
		return err
	}
	if _, err := io.Copy(dst, src); err != nil {
		dst.Close()
		return err
	}
	return dst.Close()
}

func (m *Mesh) newNode(t testing.TB, name string) *Node {
	t.Helper()
	n := &Node{name: name, m: m, dir: filepath.Join(m.root, name+".d"), run: filepath.Join(m.root, name)}
	for _, d := range []string{"home", "s", "l", "data"} {
		if err := os.MkdirAll(filepath.Join(n.dir, d), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(n.run, 0o700); err != nil {
		t.Fatal(err)
	}
	n.env = []string{"PATH=" + m.artifacts + string(os.PathListSeparator) + os.Getenv("PATH"),
		"HOME=" + filepath.Join(n.dir, "home"), "XDG_CONFIG_HOME=" + filepath.Join(n.dir, "home", "c"),
		"WARREN_STATE_DIR=" + filepath.Join(n.dir, "s"), "WARREN_RUNTIME_DIR=" + n.run,
		"WARREN_LIB_DIR=" + filepath.Join(n.dir, "l"), "TMPDIR=" + n.dir}
	return n
}

// Name is the node name.
func (n *Node) Name() string { return n.name }

// Dir is the node's own scratch directory, removed with the mesh. A program of
// the test may keep its files there.
func (n *Node) Dir() string { return n.dir }

// Env is the environment every command of the node runs in: its own HOME,
// XDG_CONFIG_HOME and WARREN_* directories, and PATH led by the artifacts
// directory. XDG_RUNTIME_DIR is not set, so a program that uses it on a host
// that has several nodes should be given one per node through Run.
func (n *Node) Env() []string { return append([]string(nil), n.env...) }

// Warren runs the warren CLI with the node's environment and returns its
// combined output.
func (n *Node) Warren(args ...string) (string, error) {
	return n.Run(nil, "warren", args...)
}

// Command returns a command that runs name with the node's environment. A bare
// name is looked up in the node's PATH: the artifacts directory first, then the
// PATH the test had when New ran, so a program a node's Programs need from the
// host is found, and a name the artifacts hold (warren, an Options.Extra
// binary) is always the scratch copy. Pass the binary in Options.Extra to be
// sure a name is the one under test. The command gets the absolute path found;
// when the name is not found, starting it fails with an error that names the
// node's PATH, even if the host's own PATH has it. A name with a separator is
// used as given. The caller sets Stdin, Stdout and the rest, and starts and
// waits for it: a long-lived server, a streamed output, or a command in the
// background all go through here. Run is the short form.
func (n *Node) Command(ctx context.Context, name string, args ...string) *exec.Cmd {
	return n.command(ctx, nil, name, args)
}

func (n *Node) command(ctx context.Context, extraEnv []string, name string, args []string) *exec.Cmd {
	env := append(n.Env(), extraEnv...)
	path, err := lookPath(envPath(env), name)
	if err != nil {
		path = name
	}
	cmd := exec.CommandContext(ctx, path, args...)
	cmd.Env = env
	if err != nil {
		cmd.Err = err // replaces whatever a lookup on the host's PATH found
	}
	return cmd
}

// Run runs name (see Command) with the node's environment plus extraEnv, with an
// empty standard input and for at most two minutes, and returns its output with
// standard output and standard error mixed (use Command and Output to get the
// standard output alone, which is what a manifest to Apply should be). A PATH in
// extraEnv replaces the node's for the program and for the lookup of name.
func (n *Node) Run(extraEnv []string, name string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cmd := n.command(ctx, extraEnv, name, args)
	cmd.Stdin = strings.NewReader("")
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// envPath is the PATH of an environment, the last one if it has several, as a
// program that reads it takes it.
func envPath(env []string) string {
	path := ""
	for _, kv := range env {
		if v, ok := strings.CutPrefix(kv, "PATH="); ok {
			path = v
		}
	}
	return path
}

// lookPath finds name in the directories of path, in order. A name with a
// separator is returned as it is.
func lookPath(path, name string) (string, error) {
	if strings.ContainsRune(name, filepath.Separator) {
		return name, nil
	}
	for _, dir := range filepath.SplitList(path) {
		if !filepath.IsAbs(dir) {
			continue
		}
		p := filepath.Join(dir, name)
		if fi, err := os.Stat(p); err == nil && fi.Mode().IsRegular() && fi.Mode().Perm()&0o111 != 0 {
			return p, nil
		}
	}
	return "", fmt.Errorf("meshtest: %q is not in the node's PATH (%s)", name, path)
}

func (n *Node) must(t testing.TB, args ...string) string {
	t.Helper()
	out, err := n.Warren(args...)
	if err != nil {
		t.Fatalf("meshtest: node %s: warren %v: %v\n%s", n.name, args, err, out)
	}
	return out
}

// Apply writes the manifest to a file and runs `warren apply` on it.
func (n *Node) Apply(manifest string) error {
	f, err := os.CreateTemp(n.dir, "apply-*.yaml")
	if err != nil {
		return err
	}
	_, err = f.WriteString(manifest)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if out, err := n.Warren("apply", "--mesh", n.m.name, "-f", f.Name()); err != nil {
		return fmt.Errorf("warren apply: %v\n%s", err, out)
	}
	return nil
}

// StatusJSON is the output of `warren status -o json`.
func (n *Node) StatusJSON() ([]byte, error) {
	out, err := n.Warren("status", "--mesh", n.m.name, "-o", "json")
	return []byte(out), err
}

// parseStatus decodes status JSON, and refuses what has none of the shape a
// status has, so a rename in Warren's output fails loudly and does not read
// as "not ready".
func parseStatus(raw []byte) (status, error) {
	var s status
	if err := json.Unmarshal(raw, &s); err != nil {
		return s, err
	}
	if s.State == "" {
		return s, errors.New("meshtest: the status has no state; Warren's `status -o json` has changed shape")
	}
	return s, nil
}

// wait polls the node's status until cond holds, with the scaled timeout of
// testwait. A status that cannot be read yet is not an error, but one that
// reads and has the wrong shape is.
func (n *Node) wait(t testing.TB, what string, cond func(status) bool) status {
	t.Helper()
	var last status
	testwait.For(t, "node "+n.name+" "+what, func() bool {
		raw, err := n.StatusJSON()
		if err != nil {
			return false
		}
		s, err := parseStatus(raw)
		if err != nil {
			t.Fatal(err)
		}
		last = s
		return cond(s)
	})
	return last
}

// WaitProgram waits until the node's status shows the program in the state
// (for example "running"), and fails t after testwait's timeout.
func (n *Node) WaitProgram(t testing.TB, program, state string) {
	t.Helper()
	n.wait(t, "to have program "+program+" "+state, func(s status) bool { return s.programIs(program, state) })
}

// Logs is the tail of a program's log on the node, for a failure message.
func (n *Node) Logs(program string) string {
	out, _ := n.Warren("logs", program, "--mesh", n.m.name, "--tail", "20")
	return out
}

// presetFile signs a copy of the preset whose TCP link listens on a loopback
// port of the system's choosing and advertises the loopback address.
func (n *Node) presetFile(t testing.TB) string {
	m := n.m
	t.Helper()
	raw, err := os.ReadFile(m.preset)
	if err != nil {
		t.Fatal(err)
	}
	re := regexp.MustCompile(`(?m)(name: tcp\nspec:\n)(  artifact: )`)
	if !re.Match(raw) {
		t.Fatal("meshtest: the preset's tcp Program is not where the package expects it")
	}
	out := re.ReplaceAll(raw, []byte("${1}  args: [\"--listen\", \"127.0.0.1:0\", \"--advertise\", \"127.0.0.1\"]\n${2}"))
	path := filepath.Join(n.dir, "preset.yaml")
	if err := os.WriteFile(path, out, 0o600); err != nil {
		t.Fatal(err)
	}
	runSetup(t, t.Context(), scratchEnv(filepath.Join(m.root, "setup"), m.artifacts), "sign the preset", m.warren, "preset", "build", "--key", m.key, path)
	return path
}

// install starts the node's supervisor and runs warren node install, with
// extra flags (the join file of a joiner). The TCP link listens on a loopback
// port the system chose and the WireGuard link on an ephemeral UDP port, so no
// node binds a port that another mesh, or the host's own Warren, uses.
func (n *Node) install(t testing.TB, extra []string) {
	m := n.m
	t.Helper()
	n.startSupervisor(t)
	wg := filepath.Join(n.dir, "wireguard.json")
	if err := os.WriteFile(wg, []byte(`{"listenPort": 0, "allowLoopbackEndpoints": true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	args := append([]string{"node", "install", "--mesh", m.name, "--node", n.name, "--preset", n.presetFile(t), "--artifacts", m.artifacts,
		"--trust-key", m.trust, "--link-config", "wireguard-netstack=" + wg}, extra...)
	n.must(t, args...)
}

// proc is a supervisor the mesh started.
type proc struct {
	state string

	mu      sync.Mutex
	stopped bool // stop was called; no supervisor may start after it
	cmd     *exec.Cmd
	exited  chan struct{} // closed when cmd has exited
	done    chan struct{} // closed when the goroutine that starts it is over
}

// startSupervisor does what the node's boot entry would: once install has
// written the seed, run the supervisor it names. Install waits for it.
func (n *Node) startSupervisor(t testing.TB) {
	m := n.m
	t.Helper()
	state := filepath.Join(n.dir, "s", m.name)
	log, err := os.Create(filepath.Join(n.dir, "supervisor.log"))
	if err != nil {
		t.Fatal(err)
	}
	p := &proc{state: state, done: make(chan struct{})}
	m.mu.Lock()
	m.started = append(m.started, p)
	m.mu.Unlock()
	go func() {
		defer close(p.done)
		defer log.Close()
		var seed supervisor.Seed
		if testwait.Until(m.ctx, func() bool {
			var err error
			seed, err = supervisor.ReadSeed(supervisor.SeedPath(state))
			return err == nil
		}) != nil {
			return
		}
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.stopped {
			return
		}
		cmd := exec.Command(seed.Supervisor.Path, "run", "--mesh", m.name, "--seed", supervisor.SeedPath(state))
		cmd.Env = n.env
		cmd.Stdout, cmd.Stderr = log, log
		cmd.SysProcAttr = supervisorAttr()
		if err := cmd.Start(); err != nil {
			fmt.Fprintln(log, "start:", err)
			return
		}
		p.cmd = cmd
		p.exited = make(chan struct{})
		go func() {
			_ = cmd.Wait()
			close(p.exited)
		}()
	}()
}

// stop ends every supervisor the mesh started: asked to stop, then terminated
// and, after 20 seconds, killed with its process group.
func (m *Mesh) stop() {
	m.mu.Lock()
	started := append([]*proc(nil), m.started...)
	m.mu.Unlock()
	for _, p := range started {
		stopOne(p)
	}
}

func stopOne(p *proc) {
	p.mu.Lock()
	p.stopped = true
	cmd, exited := p.cmd, p.exited
	p.mu.Unlock()
	if cmd == nil {
		return
	}
	if seed, err := supervisor.ReadSeed(supervisor.SeedPath(p.state)); err == nil {
		c := supervisor.NewClient(filepath.Join(seed.RuntimeDir, "lifecycle.sock"))
		c.Token = seed.Token
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = c.Do(ctx, http.MethodPost, "stop", nil, nil)
		cancel()
		c.Close()
	}
	terminate(cmd.Process)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	select {
	case <-exited:
	case <-ctx.Done():
		killGroup(cmd.Process)
	}
}

func (m *Mesh) dumpLogs(t testing.TB) {
	for _, n := range m.nodes {
		if raw, err := os.ReadFile(filepath.Join(n.dir, "supervisor.log")); err == nil {
			if len(raw) > 4000 {
				raw = raw[len(raw)-4000:]
			}
			t.Logf("meshtest: node %s supervisor.log:\n%s", n.name, raw)
		}
	}
}
