//go:build unix

package daemon

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/svc"
	"github.com/warren-mesh/warren-mesh/internal/testbin"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"

	"github.com/warren-mesh/warren-mesh/internal/mesh"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/sdk/go/client"
	"github.com/warren-mesh/warren-mesh/sdk/go/link"
	"github.com/warren-mesh/warren-mesh/sdk/go/link/tcplink"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testproc"
)

// The end to end scenarios of the daemon (lifecycle of programs
// under a real supervisor, service streams across nodes), on objects: every
// program, role and policy here is a committed object, and the supervisor
// speaks supervisor contract v2.

var (
	sleeperExe    string // runs until stopped
	napperExe     string // runs until stopped, small: the program of test bundles
	updateExe     string // the update plugin
	crasherExe    string // exits 1 at once
	supervisorExe string
	buildErr      error
)

func TestMain(m *testing.M) {
	if _, child := os.LookupEnv("WARREN_CHILD_TEST"); child {
		os.Exit(m.Run())
	}
	// The test programs run from here. A run that was killed left its
	// processes behind; making the directory sweeps them.
	dir, release, err := testproc.MkdirOwned("", "wdbin-")
	if err != nil {
		panic(err)
	}
	// WARREN_E2E_PREBUILT names a directory holding the test programs built
	// beforehand, for running the compiled test on a host without Go.
	prebuilt := os.Getenv("WARREN_E2E_PREBUILT")
	build := func(name, pkg string, flags ...string) string {
		out := filepath.Join(dir, name)
		if prebuilt != "" {
			b, err := os.ReadFile(filepath.Join(prebuilt, name))
			if err == nil {
				err = os.WriteFile(out, b, 0o755)
			}
			if err != nil {
				buildErr = fmt.Errorf("prebuilt %s: %v", name, err)
			}
			return out
		}
		args := append(append([]string{"build"}, flags...), "-o", out, pkg)
		if b, err := exec.Command("go", args...).CombinedOutput(); err != nil {
			buildErr = fmt.Errorf("go build %s: %v\n%s", name, err, b)
		}
		return out
	}
	sleeperExe = build("sleeper", "./testdata/sleeper")
	napperExe = build("napper", "./testdata/napper", "-trimpath", "-ldflags=-s -w")
	crasherExe = build("crasher", "./testdata/crasher")
	supervisorExe = filepath.Join(dir, "warren-exec")
	updateExe = filepath.Join(dir, "warren-update")
	if err := testbin.BuildTo(context.Background(), dir, "warren-exec", "warren-update"); err != nil {
		buildErr = err
	}
	// Status changes must show within a test's patience.
	programStatusInterval = 50 * time.Millisecond
	code := m.Run()
	release()
	os.Exit(code)
}

// enode is a daemon with a supervisor running real processes and, once its
// Link object is applied, a TCP link plugin.
// testGuard shortens the lockout guard windows.
var testGuard = receive.GuardOptions{Ready: 4 * time.Second, Confirm: 4 * time.Second}

type enode struct {
	t      *testing.T
	name   string
	root   string
	rt     string
	libDir string // the shared binary store; empty: under the state directory
	d      *Daemon
	link   *tcplink.Link
	sup    *exec.Cmd // the supervisor process
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// newNodeLib starts a node with its binary store at lib, which several
// nodes of different meshes can share.
func newNodeLib(t *testing.T, name, lib string) *enode {
	t.Helper()
	if buildErr != nil {
		t.Skip("cannot build the test programs: ", buildErr)
	}
	// The supervisor's programs run in their own process groups and outlive
	// it, so the node's directory kills whatever still runs under it.
	n := &enode{t: t, name: name, root: testproc.Dir(t, "", "wdnode-"), libDir: lib}
	n.rt = filepath.Join(n.root, "r")
	n.start()
	t.Cleanup(n.stop)
	return n
}

func (n *enode) start() {
	t := n.t
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	n.cancel = cancel
	log := quietLog().With("node", n.name)
	d, err := Start(ctx, Config{StateDir: filepath.Join(n.root, "s"), RuntimeDir: n.rt, Log: log, LibDir: n.libDir, Mesh: n.name,
		Guard: testGuard, RolloutPoll: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	n.d = d
	cmd := exec.CommandContext(ctx, supervisorExe, "run", "--unmanaged", "--mesh", n.name,
		"--runtime-dir", n.rt, "--state-dir", filepath.Join(n.root, "s"))
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	testproc.Attach(cmd)
	cmd.WaitDelay = 25 * time.Second
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	n.sup = cmd
	n.wg.Go(func() { _ = cmd.Wait() })
	// The link plugin is not Warren's to start: an ExternalProgram fills
	// the Link role, and the plugin shows up on the socket the role made.
	if objs, _ := d.Objects(object.KindLink, "tcp", ""); len(objs) == 0 {
		apply(t, d, man(object.KindExternalProgram, "tcp", map[string]any{}), man(object.KindLink, "tcp", map[string]any{"program": "tcp"}))
	}
	l, err := tcplink.Listen(ctx, filepath.Join(n.rt, "programs", "tcp", "link.sock"), n.name, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	n.link = l
	n.wg.Add(1)
	go func() { defer n.wg.Done(); l.Run(ctx) }()
}

// stop ends the daemon, its processes and the link.
func (n *enode) stop() {
	if n.cancel != nil {
		n.cancel()
		n.wg.Wait()
		n.d.Close()
		n.cancel = nil
	}
}

func (n *enode) sees(o ...*enode) {
	var rs []link.Route
	for _, x := range o {
		if x != n {
			rs = append(rs, link.Route{Name: x.name, Address: x.link.Address()})
		}
	}
	n.link.Client.SetRoutes(rs)
}

// meshOf makes a mesh of nodes named names; the first one inits, the others
// join with its invites.
func meshOf(t *testing.T, names ...string) []*enode { return meshOfLib(t, nil, names...) }

// meshOfLib is meshOf where some nodes (by name) use a shared binary store.
func meshOfLib(t *testing.T, libs map[string]string, names ...string) []*enode {
	t.Helper()
	var ns []*enode
	for _, name := range names {
		ns = append(ns, newNodeLib(t, name, libs[name]))
	}
	for _, n := range ns {
		n.sees(ns...)
		testwait.For(t, n.name+" link", func() bool { l := n.d.Node().Links()["tcp"]; _, up := l.Up(); return up })
	}
	if err := ns[0].d.Node().Init(ns[0].name); err != nil {
		t.Fatal(err)
	}
	ns[0].d.joined()
	for _, n := range ns[1:] {
		code, err := ns[0].d.Node().Invite("", "tcp", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if err := n.d.Node().Join(context.Background(), mesh.JoinOptions{Code: &code}); err != nil {
			t.Fatal(err)
		}
		n.d.joined()
	}
	testwait.For(t, "channels", func() bool {
		for _, n := range ns {
			if len(n.d.Node().PeersUp()) != len(ns)-1 {
				return false
			}
		}
		return true
	})
	// A name resolves only once the joiner's own name record has reached
	// the node resolving it, which can lag the channel coming up.
	testwait.For(t, "names", func() bool {
		for _, n := range ns {
			for _, o := range ns {
				if n.d.Node().KeyOf(o.name) != o.d.Node().Self() {
					return false
				}
			}
		}
		return true
	})
	return ns
}

func (n *enode) program(name string) (ProgramStatus, bool) {
	for _, p := range n.d.Programs() {
		if p.Name == name {
			return p, true
		}
	}
	return ProgramStatus{}, false
}

func (n *enode) wantState(name, state string) ProgramStatus {
	n.t.Helper()
	var p ProgramStatus
	testwait.For(n.t, n.name+": "+name+" "+state, func() bool {
		var ok bool
		p, ok = n.program(name)
		return ok && p.State == state
	})
	return p
}

// statusAt is a node's Status of a name as another node (or itself)
// holds it, or nil.
func statusAt(holder, about *enode, name string) map[string]any {
	id := object.Identity{Kind: object.KindStatus, Scope: about.d.Node().Self(), Name: name}
	row, err := holder.d.Node().Store().Version(id.Key(), about.d.Node().Self())
	if err != nil || row.Tomb {
		return nil
	}
	v, err := holder.d.Node().Store().Blob(row.Digest)
	if err != nil {
		return nil
	}
	var body map[string]any
	_ = json.Unmarshal(v.Object.Body, &body)
	return body
}

func TestProgramLifecycleUnderSupervisor(t *testing.T) {
	n := meshOf(t, "laptop")[0]
	ctx := context.Background()
	apply(t, n.d, prog("app", sleeperExe), service("app", "app", map[string]any{"protocols": []string{"app/1"}}))
	p := n.wantState("app", supervisor.StateRunning)
	if p.PID == 0 || p.Supervisor != "exec" || p.Instance != "i1" || !p.Enabled || len(p.Roles) != 1 || p.Roles[0] != "service:app" {
		t.Fatalf("running program: %+v", p)
	}
	// The process got its directory and its instance.
	env, err := os.ReadFile(fmt.Sprintf("/proc/%d/environ", p.PID))
	if err == nil {
		for _, want := range []string{"WARREN_PROGRAM_DIR=" + filepath.Join(n.rt, "programs", "app"), "WARREN_INSTANCE=i1"} {
			if !strings.Contains(string(env), want) {
				t.Errorf("the process environment lacks %s", want)
			}
		}
	}
	testwait.For(t, "Status program.app", func() bool { b := statusAt(n, n, "program.app"); return b != nil && b["state"] == "running" })
	testwait.For(t, "Status node.summary", func() bool {
		b := statusAt(n, n, "node.summary")
		return b != nil && b["platform"] != "" && b["generation"] == float64(4) && len(b["links"].([]any)) == 1
	})

	// Stop and start are the Program's spec.enabled.
	if _, err := n.d.SetEnabled(ctx, "", "app", false); err != nil {
		t.Fatal(err)
	}
	n.wantState("app", supervisor.StateStopped)
	testwait.For(t, "Status says stopped", func() bool { b := statusAt(n, n, "program.app"); return b != nil && b["state"] == "stopped" })
	if _, err := n.d.SetEnabled(ctx, "", "app", true); err != nil {
		t.Fatal(err)
	}
	p2 := n.wantState("app", supervisor.StateRunning)
	if p2.PID == p.PID {
		t.Fatal("start did not start a new process")
	}

	// A changed spec replaces the process.
	apply(t, n.d, prog("app", sleeperExe, "--again"))
	testwait.For(t, "replaced", func() bool { p3, _ := n.program("app"); return p3.State == supervisor.StateRunning && p3.PID != p2.PID })

	// A crashing program is restarted and shows its exits.
	apply(t, n.d, prog("bad", crasherExe))
	testwait.For(t, "crash loop seen", func() bool {
		p, _ := n.program("bad")
		return p.LastExit != nil && p.LastExit.Code != nil && *p.LastExit.Code == 1 && p.Restarts > 0
	})

	// What cannot run yet says why, and does not disturb the rest.
	apply(t, n.d, man(object.KindProgram, "later", map[string]any{"artifact": "sha256:" + strings.Repeat("ab", 32)}),
		man(object.KindProgram, "rel", map[string]any{"path": "bin/rel"}))
	if p, _ := n.program("later"); p.State != "waiting-artifact" {
		t.Fatalf("artifact program: %+v", p)
	}
	if p, _ := n.program("rel"); p.State != "failed" || !strings.Contains(p.Detail, "absolute") {
		t.Fatalf("relative program: %+v", p)
	}
	n.wantState("app", supervisor.StateRunning)

	// The daemon restarts: the supervisor keeps the program, and the
	// committed objects say again what should run.
	n.stop()
	n.start()
	p4 := n.wantState("app", supervisor.StateRunning)
	if p4.PID == 0 {
		t.Fatal("no process after restart")
	}

	// Delete: the process stops, the sockets and the Status go.
	if _, err := n.d.Delete(ctx, "", []ObjectRef{{object.KindService, "app"}, {object.KindProgram, "app"}, {object.KindProgram, "bad"}}); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "app gone", func() bool {
		_, ok := n.program("app")
		return !ok && !exists(filepath.Join(n.rt, "programs", "app")) && statusAt(n, n, "program.app") == nil
	})
	testwait.For(t, "process stopped", func() bool { return syscallKill0(p4.PID) != nil })
}

// service runs an in-process service on a program directory: present, and
// answering each stream with "<name> heard <line>".
func (n *enode) serve(ctx context.Context, program string) *client.Client {
	n.t.Helper()
	c, err := client.New(filepath.Join(n.rt, "programs", program))
	if err != nil {
		n.t.Fatal(err)
	}
	go c.Present(ctx, nil)
	go c.Listen(ctx, func(s *client.Stream) {
		defer s.Close()
		line, _ := bufio.NewReader(s).ReadString('\n')
		fmt.Fprintf(s, "%s heard %s from %s\n", n.name, strings.TrimSpace(line), s.From)
	})
	return c
}

func TestServiceStreamsAndRemoteChanges(t *testing.T) {
	ns := meshOf(t, "laptop", "server")
	a, b := ns[0], ns[1]
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	notes := []Manifest{man(object.KindExternalProgram, "notesd", map[string]any{}),
		service("notes", "notesd", map[string]any{"protocols": []string{"notes/2"}, "allow": []string{"notes@*", "warren@laptop"}, "reach": []string{"notes@*"}, "sockets": map[string]any{"to": true}})}
	notes[1].Metadata.Labels = map[string]string{"app": "notes"}
	apply(t, a.d, notes...)
	apply(t, b.d, notes...)
	ca, _ := a.serve(ctx, "notesd"), b.serve(ctx, "notesd")

	// The directory comes from the hosting node, over the peer session.
	testwait.For(t, "notes@server in laptop's directory", func() bool {
		ss, _, _ := ca.Find(ctx, client.Query{Selector: "app=notes", Node: "server"})
		return len(ss) == 1 && ss[0].Up
	})
	conn, err := ca.Dial(ctx, "notes@server", "notes/2")
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintln(conn, "hello")
	line, _ := bufio.NewReader(conn).ReadString('\n')
	conn.Close()
	if strings.TrimSpace(line) != "server heard hello from notes@laptop" {
		t.Fatalf("stream answer %q", line)
	}
	testwait.For(t, "service to/ socket", func() bool { return exists(filepath.Join(a.rt, "programs/notesd/to/notes@server.sock")) })
	admin := filepath.Join(a.rt, "admin/to/notes@server.sock")
	testwait.For(t, "remote operator socket", func() bool { return exists(admin) })
	op, err := net.Dial("unix", admin)
	if err != nil {
		t.Fatal(err)
	}
	_ = op.SetDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok safety-net deadline, scaled
	fmt.Fprintln(op, "operator")
	line, err = bufio.NewReader(op).ReadString('\n')
	op.Close()
	if err != nil || strings.TrimSpace(line) != "server heard operator from warren@laptop" {
		t.Fatalf("operator stream %q: %v", line, err)
	}
	forged := http.Header{}
	forged.Set(svc.HeaderTo, "notes@server")
	forged.Set(svc.HeaderFrom, "admin@laptop")
	if c, err := a.d.Node().OpenStream(ctx, b.d.Node().Self(), forged); !upgrade.IsCode(err, "refused") {
		if c != nil {
			c.Close()
		}
		t.Fatalf("remote admin was not refused: %v", err)
	}

	// A change on another node is a signed request. Without a NodePolicy
	// that accepts it, the target commits nothing.
	app := []Manifest{prog("app", sleeperExe)}
	res, err := a.d.Apply(ctx, "server", app)
	if err == nil || len(res) != 1 || res[0].Outcome != "not-accepted" {
		t.Fatalf("a request without a grant: %+v %v", res, err)
	}
	apply(t, b.d, man(object.KindNodePolicy, "node", map[string]any{"accept": []any{
		map[string]any{"name": "deploy", "kinds": []string{"Program", "Service"}, "from": map[string]any{"keys": []string{a.d.Node().Self()}}}}}))
	res, err = a.d.Apply(ctx, "server", app)
	if err != nil || len(res) != 1 || res[0].Outcome != "committed" || res[0].Generation == 0 {
		t.Fatalf("a granted request: %+v %v", res, err)
	}
	b.wantState("app", supervisor.StateRunning)
	v, err := b.d.committed(object.KindProgram, "app")
	if err != nil || v.Object.Metadata.Annotations[object.AnnBy] != a.d.Node().Self() || v.Signer != b.d.Node().Self() {
		t.Fatalf("the target did not commit the request under its own key: %+v %v", v, err)
	}
	// laptop sees what server runs: server's Status reaches it by sync.
	testwait.For(t, "server's program Status at laptop", func() bool {
		s := statusAt(a, b, "program.app")
		return s != nil && s["state"] == "running"
	})
	testwait.For(t, "server's committed objects at laptop", func() bool {
		objs, err := a.d.Objects(object.KindProgram, "app", "server")
		return err == nil && len(objs) == 1
	})

	// stop --node and start --node change only spec.enabled.
	if res, err := a.d.SetEnabled(ctx, "server", "app", false); err != nil || res[0].Outcome != "committed" {
		t.Fatalf("stop --node: %+v %v", res, err)
	}
	b.wantState("app", supervisor.StateStopped)
	if res, err := a.d.SetEnabled(ctx, "server", "app", false); err != nil || res[0].Outcome != "unchanged" {
		t.Fatalf("stop --node again: %+v %v", res, err)
	}
	if _, err := a.d.SetEnabled(ctx, "server", "app", true); err != nil {
		t.Fatal(err)
	}
	b.wantState("app", supervisor.StateRunning)

	// A kind the grant does not list is refused; a guarded kind is refused
	// until the lockout guard exists.
	if res, err := a.d.Apply(ctx, "server", []Manifest{man(object.KindChild, "box", map[string]any{})}); err == nil || res[0].Outcome != "not-accepted" {
		t.Fatalf("a kind outside the grant: %+v %v", res, err)
	}

	// The grant goes: what the key deployed keeps running and is listed.
	apply(t, b.d, man(object.KindNodePolicy, "node", map[string]any{"accept": []any{}}))
	st := b.d.Status()
	if len(st.StaleBy) != 1 || st.StaleBy[0].Identity.Name != "app" || st.StaleBy[0].By != a.d.Node().Self() {
		t.Fatalf("stale-by: %+v", st.StaleBy)
	}
	b.wantState("app", supervisor.StateRunning)
	testwait.For(t, "stale-by in server's node.summary at laptop", func() bool {
		s := statusAt(a, b, "node.summary")
		if s == nil {
			return false
		}
		stale, _ := s["policy"].(map[string]any)["staleBy"].([]any)
		return len(stale) == 1
	})
	// delete --by removes them as one local generation.
	gen := st.Generation
	del, err := b.d.DeleteBy(ctx, "", "laptop")
	if err != nil || len(del) != 1 || del[0].Generation != gen+1 {
		t.Fatalf("delete --by: %+v %v (generation was %d)", del, err, gen)
	}
	testwait.For(t, "app gone from server", func() bool { _, ok := b.program("app"); return !ok })
	if st := b.d.Status(); len(st.StaleBy) != 0 {
		t.Fatalf("stale-by after delete --by: %+v", st.StaleBy)
	}

	// Peers: offsets from sync, and this node's own labels for a key.
	testwait.For(t, "clock offset of server", func() bool {
		ps := a.d.Peers()
		return len(ps) == 1 && ps[0].Name == "server" && ps[0].Up && ps[0].Clock == "ok" && ps[0].Offset != ""
	})
	if err := a.d.Node().Store().SetPeerLabels(b.d.Node().Self(), formatLabels(map[string]string{"role": "server", "site": "home"})); err != nil {
		t.Fatal(err)
	}
	if ps := a.d.Peers(); ps[0].Labels["role"] != "server" || ps[0].Labels["site"] != "home" {
		t.Fatalf("peer labels: %+v", ps[0])
	}

	// server leaves: laptop acknowledges, server wipes and ends.
	if err := b.d.Leave(ctx); err != nil {
		t.Fatal(err)
	}
	testwait.Closed(t, b.d.Done(), "the daemon to end after leaving")
	for _, f := range []string{"node.key", "warren.db", "journal.log"} {
		if exists(filepath.Join(b.root, "s", f)) {
			t.Errorf("%s survived the leave", f)
		}
	}
	if exists(filepath.Join(b.rt, "programs", "notesd", "service.sock")) {
		t.Error("a service socket survived the leave")
	}
	testwait.For(t, "laptop sees server leave", func() bool {
		st := a.d.Status()
		return st.Members == 1 && len(st.Peers) == 1 && st.Peers[0].Left && !st.Peers[0].Up
	})
	// The services of a departed node leave the directory.
	testwait.For(t, "notes@server out of the directory", func() bool {
		ss, _, _ := ca.Find(ctx, client.Query{Node: "server"})
		return len(ss) == 0
	})
}

func TestDialOnlyNodeSyncs(t *testing.T) {
	ns := meshOf(t, "laptop", "phone")
	a, b := ns[0], ns[1]
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// phone answers no peer opens: its own session carries both directions.
	apply(t, b.d, man(object.KindNodePolicy, "node", map[string]any{"accept": []any{}, "listen": false}))
	testwait.For(t, "one session, dialled by phone", func() bool {
		return len(a.d.Node().PeersUp()) == 1 && len(b.d.Node().PeersUp()) == 1
	})
	apply(t, b.d, man(object.KindExternalProgram, "notes", map[string]any{}), service("notes", "notes", map[string]any{"allow": []string{"*@*"}}))
	b.serve(ctx, "notes")
	// The session laptop dialled before phone stopped listening closes under
	// laptop's directory poll. The poll must move to phone's session at once:
	// it used to wait out its 45 s request timeout on the dead one first. The
	// bound sits far below that and far above the ~2 s it takes.
	testwait.ForUpTo(t, 15*time.Second, "laptop sees a dial-only node's service", func() bool {
		e, ok := a.d.Services().Lookup("notes@phone")
		return ok && e.Up
	})
}

func TestStoreViewSeparatesRemoteKinds(t *testing.T) {
	nodes := meshOf(t, "laptop", "server")
	a, b := nodes[0], nodes[1]
	role := storeFixture(t, a.d, "ServiceName", "Program")
	apply(t, a.d, prog("local-app", sleeperExe))
	apply(t, b.d, prog("remote-app", sleeperExe), man(object.KindServiceName, "echo", map[string]any{}))
	if res, err := b.d.Apply(context.Background(), "laptop", []Manifest{prog("requested-app", sleeperExe)}); err == nil ||
		len(res) != 1 || res[0].Outcome != "not-accepted" {
		t.Fatalf("remote request: %+v %v", res, err)
	}
	testwait.For(t, "remote workload and ServiceName synced", func() bool {
		objects, _ := a.d.Objects("Program", "remote-app", "server")
		names, _ := a.d.Objects("ServiceName", "echo", "server")
		return len(objects) == 1 && len(names) == 1
	})
	objects, _, err := a.d.Node().Engine().StoreView(role, "", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	var own, shared bool
	for _, v := range objects {
		switch v.Object.Kind {
		case "Program":
			if v.Role() != object.RoleCommitted || v.Signer != a.d.Node().Self() {
				t.Fatalf("view exposed a request or a remote workload: %s", v.Key())
			}
			own = own || v.Object.Metadata.Name == "local-app"
		case "ServiceName":
			shared = shared || v.Signer == b.d.Node().Self() && v.Object.Metadata.Name == "echo"
		default:
			t.Fatalf("view exposed undeclared kind %s", v.Object.Kind)
		}
	}
	if !own || !shared {
		t.Fatalf("view missing local workload or mesh wish: local=%t mesh=%t", own, shared)
	}
}

func TestReplaceRoutesByReadyInstance(t *testing.T) {
	n := meshOf(t, "alpha")[0]
	app := func(label string) Manifest {
		return man(object.KindProgram, "echo", map[string]any{
			"path": sleeperExe, "args": []string{"--serve", label},
			"replace": map[string]string{"ready": "presence", "grace": "2s"},
		})
	}
	apply(t, n.d, app("original"), service("echo", "echo", map[string]any{}))
	first := n.wantState("echo", supervisor.StateRunning)
	admin := filepath.Join(n.rt, "admin", "to", "echo@alpha.sock")
	testwait.For(t, "active echo service", func() bool { return exists(admin) })
	dial := func() net.Conn {
		t.Helper()
		c, err := net.Dial("unix", admin)
		if err != nil {
			t.Fatal(err)
		}
		_ = c.SetDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok safety-net deadline, scaled
		t.Cleanup(func() { c.Close() })
		return c
	}
	echo := func(c net.Conn, label string) {
		t.Helper()
		_, err := fmt.Fprintln(c, "message")
		if err != nil {
			t.Fatal(err)
		}
		answer, err := bufio.NewReader(c).ReadString('\n')
		if err != nil || answer != label+":message\n" {
			t.Fatalf("answer from %s: %q %v", label, answer, err)
		}
	}
	oldStream := dial()
	echo(oldStream, "original")
	apply(t, n.d, app("candidate"))
	var candidate supervisor.Status
	testwait.For(t, "two concurrent echo processes", func() bool {
		var old bool
		for _, s := range n.d.sup.Instances() {
			if s.ID != "echo" {
				continue
			}
			if s.Current && s.PID == first.PID {
				old = true
			}
			if s.State == supervisor.StateStarting && s.PID > 0 && s.PID != first.PID {
				candidate = s
			}
		}
		return old && candidate.PID != 0
	})
	if candidate.Launch == "" || candidate.Instance == first.Instance {
		t.Fatalf("candidate shares the old launch: %+v", candidate)
	}
	socket := filepath.Join(n.rt, "programs", "echo", "service.sock")
	raw, err := net.Dial("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	req, _ := http.NewRequest(http.MethodGet, "http://warren/v1/service/self", nil)
	if err := req.Write(raw); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(raw), req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 409 {
		t.Fatalf("ambiguous request status %d", resp.StatusCode)
	}
	_ = resp.Body.Close()
	_ = raw.Close()
	echo(dial(), "original")
	if err := os.WriteFile(filepath.Join(n.rt, "programs", "echo", "enable-candidate"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "candidate routing", func() bool {
		for _, s := range n.d.sup.Instances() {
			if s.ID == "echo" && s.Current && s.PID == candidate.PID {
				return true
			}
		}
		return false
	})
	echo(dial(), "candidate")
	echo(oldStream, "original")
	testwait.For(t, "old process stopped after grace", func() bool { return syscallKill0(first.PID) != nil })
	if _, err := oldStream.Read(make([]byte, 1)); err == nil {
		t.Fatal("old stream survived the grace period")
	}
}

func TestRemoteRawListenIsNotAccepted(t *testing.T) {
	ns := meshOf(t, "laptop", "server")
	a, b := ns[0], ns[1]
	apply(t, b.d, man(object.KindNodePolicy, "node", map[string]any{"accept": []any{
		map[string]any{"name": "deploy", "kinds": []string{"Program", "Service"}, "from": map[string]any{"keys": []string{a.d.Node().Self()}}}}}))
	ctx := context.Background()
	res, err := a.d.Apply(ctx, "server", []Manifest{service("docker", "x", map[string]any{"inbound": "raw", "listen": "/var/run/docker.sock"})})
	if err == nil || len(res) != 1 || res[0].Outcome != "not-accepted" || !strings.Contains(res[0].Reason, "listen") {
		t.Fatalf("a remote raw Service listening outside its program directory: %+v %v", res, err)
	}
	if _, err := b.d.committed(object.KindService, "docker"); err == nil {
		t.Fatal("the target committed it")
	}
	// Inside the program's directory a remote request is fine.
	res, err = a.d.Apply(ctx, "server", []Manifest{service("ok", "x", map[string]any{"inbound": "raw",
		"listen": filepath.Join(b.rt, "programs", "x", "app.sock")})})
	if err != nil || len(res) != 1 || res[0].Outcome != "committed" {
		t.Fatalf("a remote raw Service listening in its program directory: %+v %v", res, err)
	}
}
