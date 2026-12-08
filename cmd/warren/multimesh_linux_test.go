package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/bundle"
	"github.com/warren-mesh/warren-mesh/internal/daemon"
	"github.com/warren-mesh/warren-mesh/internal/invite"
	"github.com/warren-mesh/warren-mesh/internal/preset"
	"github.com/warren-mesh/warren-mesh/internal/testbin"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testproc"
	"github.com/warren-mesh/warren-mesh/sdk/go/version"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// Several meshes on one host. Four daemons run for two meshes: the host
// has "alpha" (node ha) and "beta" (node hb), installed side by side with the
// exec supervisor, one state base, one runtime base and one binary store;
// node pa joins alpha and node pb joins beta from their own directories. All
// of it talks over the real TCP link, one port per mesh. Everything is under
// temporary directories; the systemd tool is a stub, so no unit is real.

type hostNode struct {
	name    string
	home    string
	state   string // the base: <state>/<mesh>
	runtime string // the base: <runtime>/<mesh>
	lib     string
	presets string
	env     []string
}

type hostEnv struct {
	t      *testing.T
	ctx    context.Context
	bins   string
	warren string
	key    string
	priv   []byte
	arch   string
	root   string
	short  string
}

func (e *hostEnv) newNode(name string) *hostNode {
	e.t.Helper()
	home := filepath.Join(e.root, name)
	n := &hostNode{name: name, home: home, state: filepath.Join(home, "s"), runtime: filepath.Join(e.short, name),
		lib: filepath.Join(home, "l"), presets: filepath.Join(home, "p")}
	for _, d := range []string{n.home, n.state, n.runtime, n.presets} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			e.t.Fatal(err)
		}
	}
	var env []string
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "WARREN_") && !strings.HasPrefix(kv, "XDG_") && !strings.HasPrefix(kv, "HOME=") {
			env = append(env, kv)
		}
	}
	n.env = append(env, "PATH="+e.bins+string(os.PathListSeparator)+os.Getenv("PATH"), "HOME="+home,
		"XDG_CONFIG_HOME="+filepath.Join(home, "c"), "WARREN_STATE_DIR="+n.state, "WARREN_RUNTIME_DIR="+n.runtime,
		"WARREN_LIB_DIR="+n.lib, "WARREN_PRESET_DIR="+n.presets)
	return n
}

// preset writes a signed linux-exec preset for n whose tcp Program has the
// extra arguments given (the plugin's own flags: advertise address, peers).
func (e *hostEnv) preset(n *hostNode, bins string, args ...string) {
	e.t.Helper()
	raw, err := preset.Build("linux-exec", e.arch, version.Release, bins)
	if err != nil {
		e.t.Fatal(err)
	}
	doc := string(raw)
	m, err := bundle.ParseManifest(map[string][]byte{bundle.ManifestName: raw})
	if err != nil {
		e.t.Fatal(err)
	}
	for _, o := range m.Objects {
		if o.Kind != "Program" || o.Metadata.Name != "tcp" {
			continue
		}
		var spec struct{ Artifact string }
		if err := json.Unmarshal(o.Spec, &spec); err != nil {
			e.t.Fatal(err)
		}
		quoted := make([]string, len(args))
		for i, a := range args {
			quoted[i] = "'" + a + "'"
		}
		doc = strings.Replace(doc, "  artifact: "+spec.Artifact, "  args: ["+strings.Join(quoted, ", ")+"]\n  artifact: "+spec.Artifact, 1)
	}
	if len(args) > 0 && doc == string(raw) {
		e.t.Fatal("did not set the preset's tcp arguments")
	}
	path := filepath.Join(n.presets, preset.Filename("linux-exec", e.arch))
	putTestFile(e.t, path, doc, 0o600)
	sig, err := bundle.Sign(e.priv, []byte(doc), "throwaway test key")
	if err != nil {
		e.t.Fatal(err)
	}
	putTestFile(e.t, path+".minisig", string(sig), 0o600)
}

// run runs the warren CLI as n.
func (e *hostEnv) run(n *hostNode, extraEnv []string, args ...string) (string, error) {
	e.t.Helper()
	if len(args) > 2 && args[0] == "--mesh" {
		// The command comes first; flags may follow it.
		args = append(append([]string(nil), args[2:]...), args[0], args[1])
	}
	// Longer than the daemon's own two-minute join wait, so the CLI's error
	// surfaces instead of a kill.
	ctx, cancel := context.WithTimeout(e.ctx, 3*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, e.warren, args...)
	cmd.Env = append(append([]string(nil), n.env...), extraEnv...)
	cmd.Stdin = strings.NewReader("")
	raw, err := cmd.CombinedOutput()
	return string(raw), err
}

func (e *hostEnv) ok(n *hostNode, mesh string, args ...string) string {
	e.t.Helper()
	out, err := e.run(n, nil, append([]string{"--mesh", mesh}, args...)...)
	if err != nil {
		e.t.Fatalf("%s %s %v: %v\n%s", n.name, mesh, args, err, out)
	}
	return out
}

func (e *hostEnv) status(n *hostNode, mesh string) (daemon.Status, error) {
	var s daemon.Status
	out, err := e.run(n, nil, "--mesh", mesh, "status", "-o", "json")
	if err != nil {
		return s, fmt.Errorf("%v: %s", err, out)
	}
	return s, json.Unmarshal([]byte(out), &s)
}

// install installs a mesh on n and starts the supervisor the way a boot
// entry would.
func (e *hostEnv) install(n *hostNode, mesh string, args ...string) (string, error) {
	e.t.Helper()
	startMeshSupervisor(e.t, n, mesh)
	return e.run(n, nil, append([]string{"--mesh", mesh, "node", "install", "--preset", "linux-exec", "--artifacts", e.bins,
		"--trust-key", e.key}, args...)...)
}

func startMeshSupervisor(t *testing.T, n *hostNode, mesh string) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan *exec.Cmd, 1)
	ended := make(chan error, 1)
	state := filepath.Join(n.state, mesh)
	go func() {
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for {
			s, err := supervisor.ReadSeed(supervisor.SeedPath(state))
			if err == nil {
				cmd := exec.Command(s.Supervisor.Path, "run", "--mesh", mesh, "--seed", supervisor.SeedPath(state))
				testproc.Attach(cmd)
				cmd.Env = n.env
				log, err := os.Create(filepath.Join(n.home, "supervisor-"+mesh+".log"))
				if err != nil {
					ended <- err
					return
				}
				defer log.Close()
				cmd.Stdout, cmd.Stderr = log, log
				if err := cmd.Start(); err != nil {
					ended <- err
					return
				}
				// Where a stub systemctl finds it to stop it, as systemd would.
				putTestFile(t, filepath.Join(n.home, "supervisor-"+mesh+".pid"), strconv.Itoa(cmd.Process.Pid), 0o600)
				started <- cmd
				ended <- cmd.Wait()
				return
			}
			select {
			case <-ctx.Done():
				ended <- nil
				return
			case <-tick.C:
			}
		}
	}()
	t.Cleanup(func() {
		if t.Failed() {
			if raw, err := os.ReadFile(filepath.Join(n.home, "supervisor-"+mesh+".log")); err == nil {
				if len(raw) > 6000 {
					raw = raw[len(raw)-6000:]
				}
				t.Logf("supervisor log of %s on %s:\n%s", mesh, n.name, raw)
			}
			logFiles, _ := filepath.Glob(filepath.Join(state, "logs", "*", "*.log"))
			for _, f := range logFiles {
				if raw, err := os.ReadFile(f); err == nil {
					lines := strings.Split(strings.TrimRight(string(raw), "\n"), "\n")
					if len(lines) > 60 {
						lines = lines[len(lines)-60:]
					}
					t.Logf("daemon log %s of %s on %s (last %d lines):\n%s", filepath.Join(filepath.Base(filepath.Dir(f)), filepath.Base(f)), mesh, n.name, len(lines), strings.Join(lines, "\n"))
				}
			}
		}
		cancel()
		select {
		case cmd := <-started:
			if s, err := supervisor.ReadSeed(supervisor.SeedPath(state)); err == nil {
				c := supervisor.NewClient(filepath.Join(s.RuntimeDir, "lifecycle.sock"))
				c.Token = s.Token
				defer c.Close()
				stop, done := context.WithTimeout(context.Background(), 4*time.Second)
				_ = c.Do(stop, http.MethodPost, "stop", nil, nil)
				done()
			}
			_ = cmd.Process.Signal(syscall.SIGTERM)
			grace := time.NewTimer(testwait.Timeout()) // testwait:ok safety-net timeout, scaled
			defer grace.Stop()
			select {
			case <-ended:
			case <-grace.C:
				_ = cmd.Process.Kill()
				<-ended
				t.Errorf("supervisor of %s on %s did not stop", mesh, n.name)
			}
		case err := <-ended:
			if err != nil {
				t.Errorf("supervisor of %s on %s: %v", mesh, n.name, err)
			}
		}
	})
}

func hostPort(t *testing.T) int { return freePort(t) }

// tcpConfig writes the file for the shared section that gives a node's tcp
// Link its port and returns the --link-shared value for it.
func (e *hostEnv) tcpConfig(n *hostNode, port int) string {
	path := filepath.Join(n.home, fmt.Sprintf("tcp-%d.yaml", port))
	putTestFile(e.t, path, fmt.Sprintf("port: %d\n", port), 0o600)
	return "tcp=" + path
}

func (e *hostEnv) waitStatus(n *hostNode, mesh, what string, ok func(daemon.Status) bool) daemon.Status {
	e.t.Helper()
	var last daemon.Status
	var lastErr error
	defer func() {
		if e.t.Failed() {
			e.t.Logf("%s/%s: last status while waiting for %s: %+v, %v", n.name, mesh, what, last, lastErr)
		}
	}()
	testwait.For(e.t, fmt.Sprintf("%s/%s: %s", n.name, mesh, what), func() bool {
		last, lastErr = e.status(n, mesh)
		return lastErr == nil && ok(last)
	})
	return last
}

func up(peers int) func(daemon.Status) bool {
	return func(s daemon.Status) bool {
		n := 0
		for _, p := range s.Peers {
			if p.Up {
				n++
			}
		}
		return s.State == "active" && s.Members == peers+1 && n == peers && s.Links["tcp"].Up
	}
}

func newHostEnv(t *testing.T) *hostEnv {
	t.Helper()
	if runtime.GOOS != "linux" {
		t.Skip("the exec supervisor stub setup is Linux only")
	}
	// Registered first, so their cleanups run last: the exec supervisor
	// leaves programs running when it stops (they are adopted by the next
	// one), so every process started under these directories is killed then,
	// and by the next run if this one was killed.
	root := testproc.Dir(t, "", "wm-")
	short := testproc.Dir(t, "", "wm-")
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	t.Cleanup(cancel)
	e := &hostEnv{t: t, ctx: ctx, root: root, short: short, arch: runtime.GOOS + "/" + runtime.GOARCH}
	e.bins = filepath.Join(root, "bin")
	if err := os.Mkdir(e.bins, 0o700); err != nil {
		t.Fatal(err)
	}
	testbin.Build(t, ctx, e.bins, "warren", "warren-exec", "warren-link-ssh", "warren-link-tcp", "warren-link-wireguard-netstack", "warren-tailscale", "warren-update")
	sleeper := exec.CommandContext(ctx, "go", "build", "-o", filepath.Join(e.bins, "sleeper"), "./testdata/sleeper")
	if out, err := sleeper.CombinedOutput(); err != nil {
		t.Fatalf("build sleeper: %v\n%s", err, out)
	}
	putTestFile(t, filepath.Join(e.bins, "systemctl"), fakeSystemctl, 0o700)
	e.warren = filepath.Join(e.bins, "warren")
	pub, priv, err := bundle.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	k, err := bundle.ParseTrustKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	e.key, e.priv = k.String(), priv
	return e
}

func TestTwoMeshesOnOneHost(t *testing.T) {
	e := newHostEnv(t)
	host := e.newNode("h")
	pa, pb := e.newNode("pa"), e.newNode("pb")
	portAlpha, portBeta, portPA, portPB := hostPort(t), hostPort(t), hostPort(t), hostPort(t)
	addr := func(p int) string { return fmt.Sprintf("127.0.0.1:%d", p) }
	e.preset(host, e.bins, "--advertise", addr(portAlpha))
	// The peers' TCP links also have a static route into the OTHER mesh, so
	// the test proves a member of one mesh can dial the other's port and
	// still gets nowhere.
	e.preset(pa, e.bins, "--advertise", addr(portPA), "--peer", "hb="+addr(portBeta))
	e.preset(pb, e.bins, "--advertise", addr(portPB), "--peer", "ha="+addr(portAlpha))

	// Mesh names are validated before anything is made.
	for _, bad := range []string{"..", "a/b", "Alpha", "lib", "con", "a_b", strings.Repeat("a", 17)} {
		out, err := e.run(host, nil, "--mesh", bad, "node", "install", "--preset", "linux-exec", "--artifacts", e.bins, "--trust-key", e.key)
		if err == nil || !strings.Contains(out, "mesh name") {
			t.Fatalf("mesh %q: %v %s", bad, err, out)
		}
	}
	if entries, _ := os.ReadDir(host.state); len(entries) != 0 {
		t.Fatalf("a refused mesh name made state: %v", entries)
	}

	// The first mesh. The link's port is in the Link's shared section, set at
	// install with the generic --link-shared; the core knows no provider.
	if out, err := e.install(host, "alpha", "--node", "ha", "--link-shared", e.tcpConfig(host, portAlpha)); err != nil {
		t.Fatalf("install alpha: %v\n%s", err, out)
	}
	ha := e.waitStatus(host, "alpha", "alpha active", up(0))
	// A section for a Link the preset does not have is refused, and nothing
	// is installed. An install retried with other Link values is a different
	// attempt than the one recorded, and the refusal names the Link and
	// the section.
	for _, flag := range []string{"--link-config", "--link-shared"} {
		out, err := e.run(host, nil, "--mesh", "beta", "node", "install", "--preset", "linux-exec", "--artifacts", e.bins, "--trust-key", e.key,
			"--node", "hb", flag, "nosuch="+filepath.Join(host.home, "tcp-"+strconv.Itoa(portAlpha)+".yaml"))
		if err == nil || !strings.Contains(out, flag+`: the preset has no Link "nosuch"`) {
			t.Fatalf("%s for a missing Link: %v\n%q", flag, err, out)
		}
		if _, err := os.Stat(filepath.Join(host.state, "beta", "install.json")); err == nil {
			t.Fatal("the refused install left a record")
		}
	}
	out, err := e.run(host, nil, "--mesh", "alpha", "node", "install", "--preset", "linux-exec", "--artifacts", e.bins, "--trust-key", e.key,
		"--node", "ha", "--link-shared", e.tcpConfig(host, hostPort(t)))
	if err == nil || !strings.Contains(out, "different install attempt") || !strings.Contains(out, "shared of Link tcp") {
		t.Fatalf("a retry with other shared section: %v\n%s", err, out)
	}
	other := filepath.Join(host.home, "other-config.yaml")
	putTestFile(t, other, "self: elsewhere\n", 0o600)
	out, err = e.run(host, nil, "--mesh", "alpha", "node", "install", "--preset", "linux-exec", "--artifacts", e.bins, "--trust-key", e.key,
		"--node", "ha", "--link-shared", e.tcpConfig(host, portAlpha), "--link-config", "tcp="+other)
	if err == nil || !strings.Contains(out, "different install attempt") || !strings.Contains(out, "config of Link tcp") {
		t.Fatalf("a retry with another config section: %v\n%s", err, out)
	}
	// With its own port the second mesh installs and runs beside the first.
	e.preset(host, e.bins, "--advertise", addr(portBeta))
	if out, err := e.install(host, "beta", "--node", "hb", "--link-shared", e.tcpConfig(host, portBeta)); err != nil {
		t.Fatalf("install beta: %v\n%s", err, out)
	}
	hb := e.waitStatus(host, "beta", "beta active", up(0))
	if ha.Mesh == hb.Mesh || ha.Key == hb.Key {
		t.Fatalf("two meshes share an identity: %+v %+v", ha, hb)
	}

	// Mesh selection: --mesh, then WARREN_MESH; several meshes and no
	// choice is an error that names them; an unknown mesh is named too.
	out, err = e.run(host, nil, "status")
	if err == nil || !strings.Contains(out, "several meshes here (alpha, beta)") {
		t.Fatalf("no choice among several meshes: %v %s", err, out)
	}
	out, err = e.run(host, []string{"WARREN_MESH=beta"}, "status", "-o", "json")
	if err != nil || !strings.Contains(out, hb.Key) {
		t.Fatalf("WARREN_MESH: %v %s", err, out)
	}
	out, err = e.run(host, []string{"WARREN_MESH=beta"}, "--mesh", "alpha", "status", "-o", "json")
	if err != nil || !strings.Contains(out, ha.Key) {
		t.Fatalf("--mesh must beat WARREN_MESH: %v %s", err, out)
	}
	out, err = e.run(host, nil, "--mesh", "gamma", "status")
	if err == nil || !strings.Contains(out, `no mesh "gamma"`) || !strings.Contains(out, "alpha, beta") {
		t.Fatalf("unknown mesh: %v %s", err, out)
	}

	// Each mesh's second node joins by an invite over its own port.
	inviteFile := func(mesh string) string {
		path := filepath.Join(host.home, "invite-"+mesh)
		os.Remove(path)
		e.ok(host, mesh, "mesh", "invite", "--link", "tcp", "--out", path)
		return path
	}
	if out, err := e.install(pa, "alpha", "--node", "pa", "--link-shared", e.tcpConfig(pa, portPA), "--join-file", inviteFile("alpha")); err != nil {
		t.Fatalf("pa joins alpha: %v\n%s", err, out)
	}
	if out, err := e.install(pb, "beta", "--node", "pb", "--link-shared", e.tcpConfig(pb, portPB), "--join-file", inviteFile("beta")); err != nil {
		t.Fatalf("pb joins beta: %v\n%s", err, out)
	}
	paS := e.waitStatus(pa, "alpha", "pa in alpha", up(1))
	pbS := e.waitStatus(pb, "beta", "pb in beta", up(1))
	e.waitStatus(host, "alpha", "ha sees pa", up(1))
	e.waitStatus(host, "beta", "hb sees pb", up(1))
	if paS.Mesh != ha.Mesh || pbS.Mesh != hb.Mesh {
		t.Fatalf("joined the wrong mesh: %s %s", paS.Mesh, pbS.Mesh)
	}

	// Serving: each mesh runs a program of its own and the object syncs to
	// the other member of that mesh only.
	out1 := filepath.Join(host.home, "who-alpha")
	out2 := filepath.Join(host.home, "who-beta")
	worker := func(mesh, out string) string {
		path := filepath.Join(host.home, "worker-"+mesh+".yaml")
		script := fmt.Sprintf(`echo "$WARREN_MESH $$" > %s; sleep 3000 & trap 'kill $!; exit 0' TERM INT; wait`, out)
		doc := "kind: Program\nmetadata: {name: worker-" + mesh + "}\nspec:\n  path: /bin/sh\n  args: [-c, \"" +
			strings.ReplaceAll(strings.ReplaceAll(script, `\`, `\\`), `"`, `\"`) + "\"]\n"
		putTestFile(t, path, doc, 0o600)
		return path
	}
	e.ok(host, "alpha", "apply", "-f", worker("alpha", out1))
	e.ok(host, "beta", "apply", "-f", worker("beta", out2))
	pids := map[string]int{}
	for mesh, n := range map[string]*hostNode{"alpha": host, "beta": host} {
		s := e.waitStatus(n, mesh, mesh+" worker running", func(s daemon.Status) bool {
			for _, p := range s.Programs {
				if p.Name == "worker-"+mesh && p.State == "running" && p.PID > 0 {
					return true
				}
			}
			return false
		})
		for _, p := range s.Programs {
			if p.Name == "worker-"+mesh {
				pids[mesh] = p.PID
			}
			if strings.HasPrefix(p.Name, "worker-") && p.Name != "worker-"+mesh {
				t.Fatalf("mesh %s runs %s", mesh, p.Name)
			}
		}
	}
	if pids["alpha"] == pids["beta"] {
		t.Fatal("two meshes share a child process")
	}
	for mesh, out := range map[string]string{"alpha": out1, "beta": out2} {
		raw, err := os.ReadFile(out)
		if err != nil || strings.TrimSpace(string(raw)) != fmt.Sprintf("%s %d", mesh, pids[mesh]) {
			t.Fatalf("child of %s saw %q (pid %d): %v", mesh, raw, pids[mesh], err)
		}
		env, err := os.ReadFile(fmt.Sprintf("/proc/%d/environ", pids[mesh]))
		if err != nil || !strings.Contains("\x00"+string(env), "\x00WARREN_MESH="+mesh+"\x00") {
			t.Fatalf("child of %s has the wrong identity: %v", mesh, err)
		}
	}
	waitGet := func(n *hostNode, mesh, want string) {
		t.Helper()
		testwait.For(t, fmt.Sprintf("%s/%s to see %s", n.name, mesh, want), func() bool {
			out, err := e.run(n, nil, "--mesh", mesh, "get", "Program", "--node", "*", "-o", "json")
			return err == nil && strings.Contains(out, want)
		})
	}
	waitGet(pa, "alpha", "worker-alpha")
	waitGet(pb, "beta", "worker-beta")
	// Hold on: the peers have routes into the other mesh and have had time
	// to use them. Nothing crossed.
	time.Sleep(2 * time.Second) // testwait:ok negative check: nothing crosses between the meshes
	for _, c := range []struct {
		n          *hostNode
		mesh       string
		other, own string
		others     []string
	}{
		{pa, "alpha", "worker-beta", "worker-alpha", []string{hb.Key, pbS.Key}},
		{pb, "beta", "worker-alpha", "worker-beta", []string{ha.Key, paS.Key}},
		{host, "alpha", "worker-beta", "worker-alpha", []string{hb.Key, pbS.Key}},
		{host, "beta", "worker-alpha", "worker-beta", []string{ha.Key, paS.Key}},
	} {
		got := e.ok(c.n, c.mesh, "get", "Program", "--node", "*", "-o", "json")
		if strings.Contains(got, c.other) || !strings.Contains(got, c.own) {
			t.Fatalf("%s/%s objects: %s", c.n.name, c.mesh, got)
		}
		s, err := e.status(c.n, c.mesh)
		if err != nil || s.Members != 2 || len(s.Peers) != 1 {
			t.Fatalf("%s/%s members: %+v %v", c.n.name, c.mesh, s, err)
		}
		for _, k := range c.others {
			if strings.Contains(e.ok(c.n, c.mesh, "members", "-o", "json"), k) {
				t.Fatalf("%s/%s lists a member of the other mesh", c.n.name, c.mesh)
			}
		}
	}

	// A key of mesh A can not join mesh B: alpha's invite redirected to
	// beta's port (once with alpha's inviter, once with beta's), redeemed
	// by fresh nodes. Both are refused and beta stays at two members.
	alphaCode, err := os.ReadFile(inviteFile("alpha"))
	if err != nil {
		t.Fatal(err)
	}
	code, err := invite.Parse(string(alphaCode))
	if err != nil {
		t.Fatal(err)
	}
	for i, inviter := range []string{ha.Key, hb.Key} {
		forged := code
		forged.Address, forged.Inviter = addr(portBeta), inviter
		z := e.newNode(fmt.Sprintf("z%d", i))
		zport := hostPort(t)
		e.preset(z, e.bins, "--advertise", addr(zport))
		file := filepath.Join(z.home, "forged")
		putTestFile(t, file, forged.String(), 0o600)
		out, err := e.install(z, "zeta", "--node", "zed", "--link-shared", e.tcpConfig(z, zport), "--join-file", file)
		if err == nil || !strings.Contains(out, "invite join failed") {
			t.Fatalf("forged invite %d: %v\n%s", i, err, out)
		}
		if s, err := e.status(host, "beta"); err != nil || s.Members != 2 {
			t.Fatalf("beta after forged invite %d: %+v %v", i, s, err)
		}
	}

	// Separate files, sockets, units and children.
	for _, mesh := range []string{"alpha", "beta"} {
		for _, p := range []string{filepath.Join(host.runtime, mesh, "control.sock"), filepath.Join(host.runtime, mesh, "supervisor.sock"),
			filepath.Join(host.state, mesh, "node.key"), filepath.Join(host.state, mesh, "install.json"),
			filepath.Join(host.state, mesh, "seed.yaml"), filepath.Join(host.home, "c", "systemd", "user", "warren-exec-"+mesh+".service")} {
			if _, err := os.Lstat(p); err != nil {
				t.Fatalf("mesh %s: %v", mesh, err)
			}
		}
		for _, dir := range []string{filepath.Join(host.runtime, mesh), filepath.Join(host.state, mesh)} {
			if fi, err := os.Stat(dir); err != nil || fi.Mode().Perm() != 0o700 {
				t.Fatalf("%s: %v %v", dir, fi, err)
			}
		}
		unit, _ := os.ReadFile(filepath.Join(host.home, "c", "systemd", "user", "warren-exec-"+mesh+".service"))
		if !strings.Contains(string(unit), "--mesh \""+mesh+"\"") || strings.Contains(string(unit), "--mesh \""+map[string]string{"alpha": "beta", "beta": "alpha"}[mesh]+"\"") {
			t.Fatalf("unit of %s: %s", mesh, unit)
		}
	}
	keyA, _ := os.ReadFile(filepath.Join(host.state, "alpha", "node.key"))
	keyB, _ := os.ReadFile(filepath.Join(host.state, "beta", "node.key"))
	if string(keyA) == string(keyB) {
		t.Fatal("two meshes share a node key")
	}
	for mesh, port := range map[string]int{"alpha": portAlpha, "beta": portBeta} {
		raw, err := os.ReadFile(filepath.Join(host.state, mesh, "install.json"))
		if err != nil || !strings.Contains(string(raw), fmt.Sprintf(`\"port\":%d`, port)) {
			t.Fatalf("install record of %s: %s %v", mesh, raw, err)
		}
		c, err := net.DialTimeout("tcp", addr(port), 2*time.Second)
		if err != nil {
			t.Fatalf("mesh %s does not listen on %d: %v", mesh, port, err)
		}
		c.Close()
	}
	for _, mesh := range []string{"alpha", "beta"} {
		raw, err := os.ReadFile(filepath.Join(host.lib, "refs", mesh))
		if err != nil || !strings.HasPrefix(string(raw), "# state "+filepath.Join(host.state, mesh)+"\n") {
			t.Fatalf("refs of %s: %q %v", mesh, raw, err)
		}
	}
	// Stopping alpha's program leaves beta's alone.
	e.ok(host, "alpha", "stop", "worker-alpha")
	e.waitStatus(host, "alpha", "alpha worker stopped", func(s daemon.Status) bool {
		for _, p := range s.Programs {
			if p.Name == "worker-alpha" {
				return p.State == "stopped"
			}
		}
		return false
	})
	if s, err := e.status(host, "beta"); err != nil || len(s.Programs) == 0 {
		t.Fatalf("beta: %+v %v", s, err)
	} else {
		for _, p := range s.Programs {
			if p.Name == "worker-beta" && p.State != "running" {
				t.Fatalf("beta's worker was disturbed: %+v", p)
			}
		}
	}

	t.Run("concurrent gc", func(t *testing.T) { concurrentGC(t, e, host, hb) })
}

// age makes the stored binary at path, and its directory, look 30 days old.
func age(t *testing.T, path string) {
	t.Helper()
	old := time.Now().Add(-30 * 24 * time.Hour) // testwait:ok a timestamp in the past, not a wait
	for _, p := range []string{path, filepath.Dir(path)} {
		if err := os.Chtimes(p, old, old); err != nil {
			t.Fatal(err)
		}
	}
}

// concurrentGC runs `warren node gc` in mesh alpha in a loop through the real
// control socket. Mesh beta runs Programs from binaries in the shared store,
// all aged to 30 days once beta lists them, so that only beta's refs file
// keeps them; it keeps rewriting that file by applying and deleting other
// Programs, while a third mesh is installed into the same store. No binary
// anybody was handed is ever removed.
func concurrentGC(t *testing.T, e *hostEnv, host *hostNode, hb daemon.Status) {
	var mu sync.Mutex
	removed := map[string]bool{}

	sleeper, err := os.ReadFile(filepath.Join(e.bins, "sleeper"))
	if err != nil {
		t.Fatal(err)
	}
	type tool struct{ ref, path string }
	var tools []tool
	prog := func(name, ref string) string {
		yaml := filepath.Join(host.home, name+".yaml")
		putTestFile(t, yaml, fmt.Sprintf("kind: Program\nmetadata: {name: %s}\nspec: {artifact: %s, args: ['3000']}\n", name, ref), 0o600)
		return yaml
	}
	for i := 0; i < 6; i++ {
		src := filepath.Join(host.home, fmt.Sprintf("tool-%d", i))
		// Each tool is its own artifact: the sleeper with bytes appended. A
		// script would not do, since the supervisor checks the running
		// executable's hash, and neither would a copy of the system sleep: a
		// multi-call coreutils (uutils, as on Ubuntu 26.04) picks the utility
		// from its own file name and exits at once as tool-N.
		putTestFile(t, src, string(sleeper)+fmt.Sprintf("\n# tool %d\n", i), 0o700)
		out := e.ok(host, "beta", "artifact", "add", src)
		ref, path, _ := strings.Cut(strings.TrimSpace(out), " ")
		tools = append(tools, tool{ref, path})
		e.ok(host, "beta", "apply", "-f", prog(fmt.Sprintf("tool-%d", i), ref))
	}
	for i, tl := range tools {
		name := fmt.Sprintf("tool-%d", i)
		e.waitStatus(host, "beta", name+" running", func(s daemon.Status) bool {
			for _, p := range s.Programs {
				if p.Name == name {
					return p.State == "running"
				}
			}
			return false
		})
		testwait.For(t, fmt.Sprintf("beta's refs to list %s", tl.ref), func() bool {
			raw, _ := os.ReadFile(filepath.Join(host.lib, "refs", "beta"))
			return strings.Contains(string(raw), tl.ref)
		})
		age(t, tl.path)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	gcRuns := 0
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			out, err := e.run(host, nil, "--mesh", "alpha", "node", "gc", "-o", "json")
			if err != nil {
				t.Errorf("gc: %v\n%s", err, out)
				return
			}
			var res daemon.GCResult
			if err := json.Unmarshal([]byte(out), &res); err != nil {
				t.Errorf("gc output: %v\n%s", err, out)
				return
			}
			mu.Lock()
			gcRuns++
			for _, h := range res.Artifacts {
				removed[h] = true
			}
			mu.Unlock()
		}
	}()

	// A third mesh is installed from binaries that are new to the store.
	bins2 := filepath.Join(e.root, "bin2")
	if err := os.Mkdir(bins2, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"warren", "warren-exec", "warren-link-ssh", "warren-link-tcp", "warren-link-wireguard-netstack", "warren-tailscale", "warren-update"} {
		raw, err := os.ReadFile(filepath.Join(e.bins, name))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(bins2, name), append(raw, []byte("\n# gamma build\n")...), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	gamma := host
	gammaPort := hostPort(t)
	e.preset(gamma, bins2, "--advertise", fmt.Sprintf("127.0.0.1:%d", gammaPort))
	startMeshSupervisor(t, gamma, "gamma")
	installed := make(chan error, 1)
	go func() {
		out, err := e.run(gamma, nil, "--mesh", "gamma", "node", "install", "--preset", "linux-exec", "--artifacts", bins2,
			"--trust-key", e.key, "--node", "hg", "--link-shared", e.tcpConfig(gamma, gammaPort))
		if err != nil {
			err = fmt.Errorf("%v\n%s", err, out)
		}
		installed <- err
	}()
	// Meanwhile beta rewrites its refs by applying and deleting Programs.
	for i := 0; i < 8; i++ {
		name := fmt.Sprintf("churn-%d", i)
		e.ok(host, "beta", "apply", "-f", prog(name, tools[i%len(tools)].ref))
		e.ok(host, "beta", "delete", "Program", name)
	}
	if err := <-installed; err != nil {
		t.Fatalf("install gamma during collection: %v", err)
	}
	e.waitStatus(gamma, "gamma", "gamma active", up(0))
	seed, err := supervisor.ReadSeed(supervisor.SeedPath(filepath.Join(gamma.state, "gamma")))
	if err != nil {
		t.Fatal(err)
	}
	needed := []string{seed.Warren.Current.Path, seed.Supervisor.Path}
	for _, tl := range tools {
		needed = append(needed, tl.path)
	}
	close(stop)
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	if gcRuns < 3 {
		t.Fatalf("alpha collected only %d times", gcRuns)
	}
	for _, p := range needed {
		if _, err := os.Stat(p); err != nil {
			t.Errorf("needed binary is gone: %v", err)
		}
		if removed[filepath.Base(filepath.Dir(p))] {
			t.Errorf("a collection reported removing %s", p)
		}
	}
	for i := range tools {
		name := fmt.Sprintf("tool-%d", i)
		s, err := e.status(host, "beta")
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range s.Programs {
			if p.Name == name && p.State != "running" {
				t.Errorf("%s is %s after the collections", name, p.State)
			}
		}
	}
}

// A port that is already taken is a plugin bind failure that the plugin
// reports clearly, not a silent wrong port: the program fails, its restarts
// show in the status, and its log names the address.
func TestLinkPortClashReported(t *testing.T) {
	e := newHostEnv(t)
	n := e.newNode("c")
	busy, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	port := busy.Addr().(*net.TCPAddr).Port
	e.preset(n, e.bins)
	if out, err := e.install(n, "clash", "--node", "cn", "--link-shared", e.tcpConfig(n, port)); err != nil {
		t.Fatalf("install: %v\n%s", err, out)
	}
	e.waitStatus(n, "clash", "tcp program failing to bind", func(s daemon.Status) bool {
		for _, p := range s.Programs {
			if p.Name == "tcp" && (p.LastExit != nil || p.Restarts > 0) {
				return !s.Links["tcp"].Up
			}
		}
		return false
	})
	var out string
	defer func() {
		if t.Failed() {
			t.Logf("last log of the clashing tcp program:\n%s", out)
		}
	}()
	testwait.For(t, "a clear bind failure in the tcp program's log", func() bool {
		out = e.ok(n, "clash", "logs", "tcp", "--tail", "50")
		return strings.Contains(out, fmt.Sprintf("cannot listen on :%d", port)) && strings.Contains(out, "in use")
	})
}

// fakeSystemctl is a user systemd that does nothing, except that disabling a
// unit with --now stops the supervisor the test started for that mesh (its
// pid is in $HOME/supervisor-<mesh>.pid), and fails once while
// $HOME/fail-disable exists. Every call is logged to $HOME/systemctl.log.
const fakeSystemctl = `#!/bin/sh
echo "$@" >> "$HOME/systemctl.log"
if [ "$2" = disable ] && [ "$3" = --now ]; then
	if [ -e "$HOME/fail-disable" ]; then
		rm "$HOME/fail-disable"
		echo "simulated systemctl failure" >&2
		exit 1
	fi
	mesh=${4#warren-exec-}
	mesh=${mesh%.service}
	pidfile="$HOME/supervisor-$mesh.pid"
	if [ -e "$pidfile" ]; then
		pid=$(cat "$pidfile")
		kill "$pid" 2>/dev/null
		while kill -0 "$pid" 2>/dev/null; do sleep 0.1; done
	fi
fi
exit 0
`
