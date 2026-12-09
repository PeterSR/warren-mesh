package wireguard_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/bundle"
	"github.com/warren-mesh/warren-mesh/internal/daemon"
	"github.com/warren-mesh/warren-mesh/internal/modules"
	"github.com/warren-mesh/warren-mesh/internal/preset"
	"github.com/warren-mesh/warren-mesh/internal/testbin"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testproc"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
	"github.com/warren-mesh/warren-mesh/sdk/go/version"
)

// The link and the mesh under test.
const (
	meshName = "wg"
	wgLink   = "wireguard-netstack"
	wgBinary = "warren-link-wireguard-netstack"
	// requireEnv turns every skip of this test into a failure, so that the CI
	// job that is its only full coverage cannot be a green job that tested
	// nothing.
	requireEnv = "WARREN_E2E_REQUIRE_WG"
)

// skipOrFail ends the test for a reason that is not a fault of the code under
// test: a skip, or a failure where requireEnv is set.
func skipOrFail(t *testing.T, format string, args ...any) {
	t.Helper()
	msg := fmt.Sprintf(format, args...)
	if os.Getenv(requireEnv) == "1" {
		t.Fatalf("%s (%s is set)", msg, requireEnv)
	}
	t.Skip(msg)
}

// The binaries are built once for every run of the test in this process
// (-count included), into a directory that TestMain removes.
var (
	binsOnce sync.Once
	binsDir  string
	binsErr  error
)

// bins returns the directory with every binary the linux-exec preset names:
// the real WireGuard plugin (testbin.BuildReal) and the rest built as usual.
func bins(t *testing.T) string {
	t.Helper()
	if runtime.GOOS != "linux" {
		skipOrFail(t, "the exec supervisor setup is Linux only")
	}
	if testing.Short() {
		skipOrFail(t, "the end-to-end test of the WireGuard link is skipped under -short")
	}
	if want := "go" + modules.ReleaseGo; runtime.Version() != want {
		skipOrFail(t, "the WireGuard plugin is built on %s only, this is %s", want, runtime.Version())
	}
	binsOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
		defer cancel()
		binsDir = filepath.Join(sharedDir, "bin")
		if binsErr = os.Mkdir(binsDir, 0o700); binsErr != nil {
			return
		}
		if binsErr = testbin.BuildTo(ctx, binsDir, "warren", "warren-exec", "warren-link-ssh", "warren-link-tcp", "warren-tailscale", "warren-update"); binsErr != nil {
			return
		}
		binsErr = testbin.BuildRealTo(ctx, binsDir, wgBinary)
		// A systemd user manager that does nothing: install enables a unit.
		if binsErr == nil {
			binsErr = os.WriteFile(filepath.Join(binsDir, "systemctl"), []byte("#!/bin/sh\necho \"$@\" >> \"$HOME/systemctl.log\"\nexit 0\n"), 0o700)
		}
	})
	if errors.Is(binsErr, testbin.ErrNeedsReleaseGo) {
		skipOrFail(t, "%v", binsErr)
	}
	if binsErr != nil {
		t.Fatal(binsErr)
	}
	return binsDir
}

// member is one Warren node of the test, with its own directories and
// supervisor.
type member struct {
	name    string
	home    string
	state   string // the base: <state>/<mesh>
	runtime string // the base: <runtime>/<mesh>
	lib     string
	presets string
	env     []string
	tcpPort int
	wgPort  int
	key     string
	sup     *supervision
}

// world is the three nodes of one attempt.
type world struct {
	t       *testing.T
	ctx     context.Context
	root    string
	bins    string
	warren  string
	trust   string
	priv    []byte
	arch    string
	members []*member
	ports   map[int]bool
}

// errPortTaken is a setup that failed because a port picked as free was taken
// by then; the caller builds the world again with new ports.
var errPortTaken = errors.New("a port picked as free was taken")

func newWorld(t *testing.T, ctx context.Context, binDir, trust string, priv []byte) *world {
	t.Helper()
	root := testproc.Dir(t, "", "wg-")
	return &world{t: t, ctx: ctx, root: root, bins: binDir, warren: filepath.Join(binDir, "warren"),
		trust: trust, priv: priv, arch: runtime.GOOS + "/" + runtime.GOARCH, ports: map[int]bool{}}
}

// freePort binds port 0, reads the port and closes it again, as the design
// says; a node that then finds the port taken is built again with new ones.
// No port is given to two nodes of the world.
func (w *world) freePort(network string) int {
	w.t.Helper()
	for range 50 {
		var port int
		switch network {
		case "tcp":
			l, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				w.t.Fatal(err)
			}
			port = l.Addr().(*net.TCPAddr).Port
			l.Close()
		default:
			l, err := net.ListenPacket("udp", "127.0.0.1:0")
			if err != nil {
				w.t.Fatal(err)
			}
			port = l.LocalAddr().(*net.UDPAddr).Port
			l.Close()
		}
		// 7779 and 7782 are the ports of the live mesh on a development
		// machine: never taken, not even when the kernel hands them out.
		if !w.ports[port] && !liveMeshPort(port) {
			w.ports[port] = true
			return port
		}
	}
	w.t.Fatal("no free port")
	return 0
}

// newMember makes the directories and the environment of a node. The
// environment is the scratch kind: HOME, the XDG directories and every
// WARREN_ variable are the node's own, so nothing here can touch the machine's
// own Warren.
func (w *world) newMember(name string) *member {
	w.t.Helper()
	home := filepath.Join(w.root, name)
	m := &member{name: name, home: home, state: filepath.Join(home, "s"), runtime: filepath.Join(w.root, name+"r"), // short: the socket paths under it must stay under 107 bytes
		lib: filepath.Join(home, "l"), presets: filepath.Join(home, "p")}
	for _, d := range []string{m.home, m.state, m.runtime, m.presets} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			w.t.Fatal(err)
		}
	}
	var env []string
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "XDG_") || strings.HasPrefix(kv, "HOME=") || strings.HasPrefix(kv, "WARREN_") || strings.HasPrefix(kv, "PATH=") || strings.HasPrefix(kv, "DBUS_SESSION_BUS_ADDRESS=") {
			continue
		}
		env = append(env, kv)
	}
	m.env = append(env, "PATH="+w.bins+string(os.PathListSeparator)+os.Getenv("PATH"), "HOME="+home,
		"XDG_STATE_HOME="+filepath.Join(home, "xs"), "XDG_RUNTIME_DIR="+filepath.Join(home, "xr"),
		"XDG_CONFIG_HOME="+filepath.Join(home, "xc"), "XDG_DATA_HOME="+filepath.Join(home, "xd"),
		"WARREN_STATE_DIR="+m.state, "WARREN_RUNTIME_DIR="+m.runtime, "WARREN_LIB_DIR="+m.lib,
		"WARREN_PRESET_DIR="+m.presets, "WARREN_BIN_DIR="+filepath.Join(home, "bin"), "WARREN_MESH="+meshName)
	m.tcpPort, m.wgPort = w.freePort("tcp"), w.freePort("udp")
	w.members = append(w.members, m)
	return m
}

func write(t *testing.T, path, data string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
}

// writePreset writes a signed linux-exec preset for m whose tcp Program
// listens on the node's own port. The tcp plugin takes its address from its
// flags, so the preset's Program is the one place the port can go.
func (w *world) writePreset(m *member) {
	w.t.Helper()
	raw, err := preset.Build("linux-exec", w.arch, version.Release, w.bins)
	if err != nil {
		w.t.Fatal(err)
	}
	doc := string(raw)
	manifest, err := bundle.ParseManifest(map[string][]byte{bundle.ManifestName: raw})
	if err != nil {
		w.t.Fatal(err)
	}
	for _, o := range manifest.Objects {
		if o.Kind != "Program" || o.Metadata.Name != "tcp" {
			continue
		}
		var spec struct{ Artifact string }
		if err := json.Unmarshal(o.Spec, &spec); err != nil {
			w.t.Fatal(err)
		}
		line := "  artifact: " + spec.Artifact
		doc = strings.Replace(doc, line, fmt.Sprintf("  args: [--listen, '127.0.0.1:%d']\n%s", m.tcpPort, line), 1)
	}
	if doc == string(raw) {
		w.t.Fatal("did not set the preset's tcp port")
	}
	// What was written must read back as the tcp Program with exactly this
	// argument list: a replacement that landed elsewhere would leave the
	// plugin on its default address, which is the live mesh's port.
	back, err := bundle.ParseManifest(map[string][]byte{bundle.ManifestName: []byte(doc)})
	if err != nil {
		w.t.Fatalf("the preset with the tcp port does not parse: %v", err)
	}
	var tcpPrograms int
	for _, o := range back.Objects {
		if o.Kind != "Program" || o.Metadata.Name != "tcp" {
			continue
		}
		tcpPrograms++
		var spec struct{ Args []string }
		if err := json.Unmarshal(o.Spec, &spec); err != nil {
			w.t.Fatal(err)
		}
		if want := []string{"--listen", fmt.Sprintf("127.0.0.1:%d", m.tcpPort)}; !slices.Equal(spec.Args, want) {
			w.t.Fatalf("the tcp Program of the preset has the arguments %q, want %q", spec.Args, want)
		}
	}
	if tcpPrograms != 1 {
		w.t.Fatalf("the preset has %d tcp Programs, want 1", tcpPrograms)
	}
	path := filepath.Join(m.presets, preset.Filename("linux-exec", w.arch))
	write(w.t, path, doc)
	sig, err := bundle.Sign(w.priv, []byte(doc), "throwaway test key")
	if err != nil {
		w.t.Fatal(err)
	}
	write(w.t, path+".minisig", string(sig))
}

// linkConfig writes the node's own section of the WireGuard Link: an explicit
// listenPort (fixed ports keep the advert the same across a plugin restart),
// the one loopback endpoint every node here reaches the others on, and the
// permission to use it.
func (w *world) linkConfig(m *member) string {
	w.t.Helper()
	path := filepath.Join(m.home, "wg-config.yaml")
	write(w.t, path, fmt.Sprintf("listenPort: %d\nendpoints: ['127.0.0.1:%d']\nallowLoopbackEndpoints: true\nautoEndpoints: false\n", m.wgPort, m.wgPort))
	return wgLink + "=" + path
}

// cli runs the warren command as m. The command comes first and the flags
// after it, as the command table reads them. Longer than the daemon's own
// waits, so its error is what shows and not a kill.
func (w *world) cli(m *member, limit time.Duration, args ...string) (string, error) {
	w.t.Helper()
	ctx, cancel := context.WithTimeout(w.ctx, limit)
	defer cancel()
	cmd := exec.CommandContext(ctx, w.warren, args...)
	cmd.Env = m.env
	cmd.Stdin = strings.NewReader("")
	raw, err := cmd.CombinedOutput()
	return string(raw), err
}

func (w *world) ok(m *member, args ...string) string {
	w.t.Helper()
	out, err := w.cli(m, w.cliLimit(3*time.Minute), args...)
	if err != nil {
		w.t.Fatalf("%s: warren %v: %v\n%s", m.name, args, err, out)
	}
	return out
}

// control is one call of the node's control API.
func (m *member) control(method, path string) ([]byte, error) {
	sock := filepath.Join(m.runtime, meshName, "control.sock")
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", sock)
	}}
	defer transport.CloseIdleConnections()
	client := http.Client{Transport: transport, Timeout: testwait.Scale(10 * time.Second)}
	req, _ := http.NewRequest(method, "http://warren/v1/control/"+path, bytes.NewReader(nil))
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err == nil && resp.StatusCode >= 300 {
		err = fmt.Errorf("%s: %s", resp.Status, raw)
	}
	return raw, err
}

// status is the node's status, as the control API gives it.
func (m *member) status() (daemon.Status, error) {
	var s daemon.Status
	raw, err := m.control(http.MethodGet, "status")
	if err != nil {
		return s, err
	}
	return s, json.Unmarshal(raw, &s)
}

// programOf is the node's status of one Program.
func programOf(s daemon.Status, name string) (daemon.ProgramStatus, bool) {
	for _, p := range s.Programs {
		if p.Name == name {
			return p, true
		}
	}
	return daemon.ProgramStatus{}, false
}

// supervision is a node's supervisor, started the way a boot entry would
// start it, once install has written its seed.
type supervision struct {
	started chan *exec.Cmd
	ended   chan error
	cancel  context.CancelFunc
	log     string
}

// startSupervisor starts, in the background, the supervisor of m as soon as
// its seed appears (install writes it), and stops it with the test. The exec
// supervisor leaves its programs running when it stops, so what is left is
// killed with everything under the test's directory (testproc).
func (w *world) startSupervisor(m *member) {
	t := w.t
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	s := &supervision{started: make(chan *exec.Cmd, 1), ended: make(chan error, 1), cancel: cancel,
		log: filepath.Join(m.home, "supervisor.log")}
	m.sup = s
	state := filepath.Join(m.state, meshName)
	go func() {
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for {
			seed, err := supervisor.ReadSeed(supervisor.SeedPath(state))
			if err == nil {
				cmd := exec.Command(seed.Supervisor.Path, "run", "--mesh", meshName, "--seed", supervisor.SeedPath(state))
				testproc.Attach(cmd)
				// Its own process group: the group of the PID recorded here
				// is the one thing killed by group.
				cmd.SysProcAttr.Setpgid = true
				cmd.Env = m.env
				log, err := os.Create(s.log)
				if err != nil {
					s.ended <- err
					return
				}
				defer log.Close()
				cmd.Stdout, cmd.Stderr = log, log
				if err := cmd.Start(); err != nil {
					s.ended <- err
					return
				}
				s.started <- cmd
				s.ended <- cmd.Wait()
				return
			}
			select {
			case <-ctx.Done():
				s.ended <- nil
				return
			case <-tick.C:
			}
		}
	}()
	t.Cleanup(func() { w.stopSupervisor(m) })
}

func (w *world) stopSupervisor(m *member) {
	t, s := w.t, m.sup
	if s == nil {
		return
	}
	m.sup = nil
	if t.Failed() {
		w.dumpLogs(m)
	}
	s.cancel()
	select {
	case cmd := <-s.started:
		state := filepath.Join(m.state, meshName)
		if seed, err := supervisor.ReadSeed(supervisor.SeedPath(state)); err == nil {
			c := supervisor.NewClient(filepath.Join(seed.RuntimeDir, "lifecycle.sock"))
			c.Token = seed.Token
			stop, done := context.WithTimeout(context.Background(), testwait.Scale(4*time.Second))
			_ = c.Do(stop, http.MethodPost, "stop", nil, nil)
			done()
			c.Close()
		}
		_ = cmd.Process.Signal(syscall.SIGTERM)
		grace := time.NewTimer(testwait.Timeout()) // testwait:ok safety-net timeout, scaled
		defer grace.Stop()
		select {
		case <-s.ended:
		case <-grace.C:
			// The group of the supervisor this test started, by its recorded PID.
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			<-s.ended
			t.Errorf("the supervisor of %s did not stop", m.name)
		}
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) // whatever is left of its group
	case err := <-s.ended:
		if err != nil {
			t.Errorf("the supervisor of %s: %v", m.name, err)
		}
	}
}

// dumpLogs prints what a failed test needs of one node: the supervisor's log
// and the tail of every program's.
func (w *world) dumpLogs(m *member) {
	t := w.t
	tail := func(path string, n int) {
		raw, err := os.ReadFile(path)
		if err != nil {
			return
		}
		lines := strings.Split(strings.TrimRight(string(raw), "\n"), "\n")
		if len(lines) > n {
			lines = lines[len(lines)-n:]
		}
		t.Logf("%s (last %d lines):\n%s", strings.TrimPrefix(path, w.root+"/"), len(lines), strings.Join(lines, "\n"))
	}
	tail(filepath.Join(m.home, "supervisor.log"), 40)
	files, _ := filepath.Glob(filepath.Join(m.state, meshName, "logs", "*", "*.log"))
	for _, f := range files {
		tail(f, 60)
	}
}

// install installs the node from its preset and gives it its supervisor.
func (w *world) install(m *member, extra ...string) (string, error) {
	w.t.Helper()
	w.writePreset(m)
	w.startSupervisor(m)
	args := append([]string{"node", "install", "--preset", "linux-exec", "--artifacts", w.bins, "--trust-key", w.trust,
		"--node", m.name, "--link-config", w.linkConfig(m)}, extra...)
	return w.cli(m, w.cliLimit(3*time.Minute), args...)
}

func pidOf(s daemon.Status, program string) int {
	if p, ok := programOf(s, program); ok && p.State == "running" {
		return p.PID
	}
	return 0
}

// The ports of a live mesh on a development machine. Nothing of this test
// binds or reaches them.
func liveMeshPort(port int) bool { return port == 7779 || port == 7782 }

// reserve is what a run keeps for itself before the go test timeout: enough
// for the cleanups that dump the logs and stop the supervisors, so a failure
// goes through t.Fatalf with its logs instead of a timeout panic (which
// deletes them).
const reserve = 90 * time.Second

// limit is d, unscaled like the argument of testwait.ForUpTo, cut to what the
// go test timeout leaves after the reserve. With no budget left it fails the
// test at once, so the logs are dumped before the deadline.
func (w *world) limit(d time.Duration) time.Duration {
	t := w.t
	t.Helper()
	deadline, ok := t.Deadline()
	if !ok {
		return d
	}
	factor := float64(testwait.Scale(time.Hour)) / float64(time.Hour)
	left := time.Duration(float64(time.Until(deadline)-testwait.Scale(reserve)) / factor)
	if left <= 0 {
		t.Fatalf("no time left of the go test timeout (the last %s are kept for the logs)", testwait.Scale(reserve))
	}
	return min(d, left)
}

// cliLimit is limit as a scaled duration, for a command.
func (w *world) cliLimit(d time.Duration) time.Duration {
	w.t.Helper()
	return testwait.Scale(w.limit(d))
}

// wait is testwait.ForUpTo with the longWait budget, cut by limit.
func (w *world) wait(what string, cond func() bool) {
	w.t.Helper()
	testwait.ForUpTo(w.t, w.limit(longWait), what, cond)
}

// kill sends SIGKILL to a process this test recorded, after checking that its
// executable is still one of this test's: a PID that was reused by a process
// of the machine is not touched.
func (w *world) kill(pid int) error {
	exe, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", pid))
	if err != nil {
		return fmt.Errorf("pid %d: %v", pid, err)
	}
	exe = strings.TrimSuffix(exe, " (deleted)")
	for _, dir := range []string{w.root, w.bins, sharedDir} {
		if strings.HasPrefix(exe, dir+"/") {
			return syscall.Kill(pid, syscall.SIGKILL)
		}
	}
	return fmt.Errorf("pid %d runs %s, which is not one of this test's executables", pid, exe)
}

// objects is the node's Objects of a kind, from every node (node "*"), as the
// control API lists them.
func (m *member) objects(kind string) ([]byte, error) {
	return m.control(http.MethodGet, "objects?kind="+kind+"&node=*")
}

// listenPorts is every port that the process holds a listening TCP socket or
// a bound UDP socket on, from /proc: the socket inodes of the process's
// descriptors against the system's socket tables.
func listenPorts(pid int) (tcp, udp []int, err error) {
	fds, err := os.ReadDir(fmt.Sprintf("/proc/%d/fd", pid))
	if err != nil {
		return nil, nil, err
	}
	own := map[string]bool{}
	for _, fd := range fds {
		target, err := os.Readlink(fmt.Sprintf("/proc/%d/fd/%s", pid, fd.Name()))
		if err == nil {
			if inode, ok := strings.CutPrefix(target, "socket:["); ok {
				own[strings.TrimSuffix(inode, "]")] = true
			}
		}
	}
	table := func(file, state string) []int {
		raw, err := os.ReadFile("/proc/net/" + file)
		if err != nil {
			return nil
		}
		var ports []int
		for _, line := range strings.Split(string(raw), "\n")[1:] {
			f := strings.Fields(line)
			if len(f) < 10 || f[3] != state || !own[f[9]] {
				continue
			}
			_, hex, ok := strings.Cut(f[1], ":")
			if !ok {
				continue
			}
			var port int
			if _, err := fmt.Sscanf(hex, "%X", &port); err == nil {
				ports = append(ports, port)
			}
		}
		return ports
	}
	tcp = append(table("tcp", "0A"), table("tcp6", "0A")...)
	udp = append(table("udp", "07"), table("udp6", "07")...)
	return tcp, udp, nil
}
