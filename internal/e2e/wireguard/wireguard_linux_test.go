package wireguard_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/bundle"
	"github.com/warren-mesh/warren-mesh/internal/daemon"
	"github.com/warren-mesh/warren-mesh/internal/mesh"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testproc"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// longWait bounds the waits that the design itself makes long: the 60 s and
// 120 s windows of the lockout guard, the 30 s attempt of a leave, the minute
// between two handshake reports of the plugin. It is scaled like every other
// timeout.
const longWait = 6 * time.Minute

// Idle budget of the last step (the numbers of the idle test of the core,
// internal/e2e/idle): the files must have stayed the same for settleQuiet
// before the window starts, and the window covers one full pass of the daemon.
const (
	settleQuiet   = 13 * time.Second
	observeWindow = 24 * time.Second
)

// The preset's objects, tcp and the WireGuard link on, on three nodes of one
// host (design 10.3). The steps run in the order of the design: each one needs
// the state the one before left.
func TestWireGuardLinkEndToEnd(t *testing.T) {
	binDir := bins(t)
	pub, priv, err := bundle.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	k, err := bundle.ParseTrustKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), testwait.Scale(40*time.Minute))
	t.Cleanup(cancel)

	started := time.Now()
	step := func(name string) func() {
		at := time.Now()
		t.Logf("step %s", name)
		return func() { t.Logf("step %s took %s", name, time.Since(at).Round(100*time.Millisecond)) }
	}
	defer func() { t.Logf("the test took %s", time.Since(started).Round(100*time.Millisecond)) }()

	// A node that finds its port taken by the time it binds is retried with
	// new ports: the world is built again.
	var w *world
	for attempt := 1; ; attempt++ {
		w = newWorld(t, ctx, binDir, k.String(), priv)
		err := w.setup()
		if err == nil {
			break
		}
		if !errors.Is(err, errPortTaken) || attempt == 3 {
			t.Fatal(err)
		}
		t.Logf("attempt %d: %v; building the nodes again with new ports", attempt, err)
		w.teardown()
	}
	n1, n2, n3 := w.members[0], w.members[1], w.members[2]
	others := func(m *member) []string {
		var out []string
		for _, o := range w.members {
			if o != m {
				out = append(out, o.name)
			}
		}
		return out
	}
	// waitAll waits on every node in turn for a condition on its status.
	waitAll := func(what string, nodes []*member, ok func(m *member, s daemon.Status) bool) {
		t.Helper()
		for _, m := range nodes {
			var last daemon.Status
			var lastErr error
			func() {
				met := false
				defer func() {
					if !met {
						raw, _ := json.MarshalIndent(map[string]any{"state": last.State, "peers": last.Peers, "routes": last.Routes, "links": last.Links, "programs": last.Programs}, "", " ")
						t.Logf("%s: the last status while waiting for %s (error %v):\n%s", m.name, what, lastErr, raw)
					}
				}()
				w.wait(fmt.Sprintf("%s: %s", m.name, what), func() bool {
					last, lastErr = m.status()
					return lastErr == nil && ok(m, last)
				})
				met = true
			}()
		}
	}

	// 1. Three nodes joined over tcp; on every node the WireGuard route to
	// every other node is up.
	done := step("1 join over tcp, then the WireGuard routes")
	waitAll("wireguard-netstack routes up", w.members, func(m *member, s daemon.Status) bool {
		return s.State == "active" && s.Members == 3 && s.Links["tcp"].Up && s.Links[wgLink].Up && routesUp(s, others(m)...)
	})
	// Every node holds the same three adverts, one version of each.
	var adverts map[string]string
	w.wait("every node to hold the three adverts, the same", func() bool {
		var err error
		if adverts, err = w.adverts(n1); err != nil {
			return false
		}
		for _, m := range w.members {
			if got, err := w.adverts(m); err != nil || len(got) != 3 || !maps.Equal(got, adverts) {
				return false
			}
		}
		return true
	})
	// Each node's plugins listen on the ports it was given, and on nothing
	// of a live mesh.
	for _, m := range w.members {
		w.checkListeners(m)
	}
	// The tcp routes name the other nodes' own addresses, and the WireGuard
	// route to n3 has an address of its own: it is what step 5 must see gone.
	for _, m := range w.members {
		s, err := m.status()
		if err != nil {
			t.Fatal(err)
		}
		w.checkTCPRoutes(m, s)
	}
	n3Routes := map[string]string{} // observer -> the address of its WireGuard route to n3
	for _, m := range []*member{n1, n2} {
		s, err := m.status()
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range s.Routes {
			if r.Link == wgLink && r.Member == n3.name && r.Status == "up" {
				n3Routes[m.name] = r.Address
			}
		}
		if n3Routes[m.name] == "" {
			t.Fatalf("%s has no up %s route to n3: %+v", m.name, wgLink, s.Routes)
		}
	}
	done()

	// 2. A plugin restarted: its routes come back, and no new advert version
	// appears (fixed ports keep the advert the same).
	done = step("2 restart a plugin")
	before, ok := w.waitProgram(n2, wgLink, 0)
	if !ok {
		t.Fatal("no running plugin on n2")
	}
	if err := w.kill(before); err != nil { // the PID this test recorded
		t.Fatal(err)
	}
	after, _ := w.waitProgram(n2, wgLink, before)
	t.Logf("n2's plugin restarted: pid %d is now %d", before, after)
	waitAll("wireguard-netstack routes up again", w.members, func(m *member, s daemon.Status) bool {
		return s.Links[wgLink].Up && routesUp(s, others(m)...)
	})
	// The new run has planned its peers (routes of its own are there only
	// after that) and so has had its one chance to publish.
	w.wait("n2's plugin to report its routes", func() bool {
		s, err := n2.status()
		return err == nil && len(routesOn(s, wgLink)) == 2 && routesUp(s, others(n2)...)
	})
	for _, m := range w.members {
		got, err := w.adverts(m)
		if err != nil {
			t.Fatal(err)
		}
		if !maps.Equal(got, adverts) {
			t.Fatalf("%s: a new advert version appeared after the restart: %v, was %v", m.name, got, adverts)
		}
	}
	done()

	// 3. tcp off: remotely on n2 and n3 from n1 (guarded; each must commit),
	// locally on n1. Every pair then has a session, on the WireGuard link, and
	// a service stream carries bytes.
	done = step("3 stop tcp everywhere")
	for _, m := range []*member{n2, n3} {
		out := w.ok(n1, "stop", "tcp", "--node", m.name)
		t.Logf("stop tcp on %s:\n%s", m.name, strings.TrimSpace(out))
		if !strings.Contains(out, "committed") || strings.Contains(out, "rolled") {
			t.Fatalf("the guarded stop of tcp on %s did not commit:\n%s", m.name, out)
		}
	}
	w.ok(n1, "stop", "tcp")
	waitAll("a session on wireguard-netstack with every other node", w.members, func(m *member, s daemon.Status) bool {
		return !s.Links["tcp"].Up && onWireGuard(s, others(m)...)
	})
	for _, m := range w.members {
		w.echoService(m)
	}
	for _, from := range w.members {
		for _, to := range others(from) {
			w.stream(from, to)
		}
	}
	done()

	// 4. With tcp off everywhere, a guarded stop of the link on n2 cuts it
	// off: the confirm cannot arrive and n2 rolls the stop back.
	done = step("4 guarded stop of the link on n2")
	guards, _, _, _ := w.guardStatus(n2)
	var reason string
	out, err := w.cli(n1, w.cliLimit(longWait), "stop", wgLink, "--node", n2.name)
	t.Logf("stop %s on n2: %v\n%s", wgLink, err, strings.TrimSpace(out))
	if err == nil {
		t.Fatalf("the guarded stop of the only link was confirmed:\n%s", out)
	}
	// How far the command got is not the contract (it may end before the
	// rollback, which n1 cannot see): n2's own guard status is. It ends as
	// rolled back, in a version that is not the one n2 had before.
	w.wait("n2's guard to be rolled back", func() bool {
		seq, state, detail, err := w.guardStatus(n2)
		if err == nil && seq != guards && state == store.GuardRolledBack {
			reason = detail
			return true
		}
		return false
	})
	if !strings.Contains(reason, "not confirmed by the principal in time") {
		t.Fatalf("n2's guard rolled back for another reason: %q", reason)
	}
	waitAll("n2's link and routes back", w.members, func(m *member, s daemon.Status) bool {
		p, _ := programOf(s, wgLink)
		return p.State == "running" && p.Enabled && onWireGuard(s, others(m)...)
	})
	done()

	// 5. Leave across a restart.
	done = step("5 leave across a restart of the plugin")
	w.ok(n1, "stop", wgLink)
	w.ok(n2, "stop", wgLink)
	waitAll("no route up with n1 or n2 (tcp is off too)", []*member{n3}, func(m *member, s daemon.Status) bool {
		return len(routesUpTo(s, others(m)...)) == 0
	})
	old, ok := w.waitProgram(n3, wgLink, 0)
	if !ok {
		t.Fatal("no running plugin on n3")
	}
	// The attempt ends after 30 s with 409: no route is up to take the Leave.
	out, err = w.cli(n3, w.cliLimit(longWait), "mesh", "leave")
	if err == nil || !strings.Contains(out, "no peer acknowledged the departure") {
		t.Fatalf("the first leave: %v\n%s", err, out)
	}
	t.Logf("the first leave: %v\n%s", err, strings.TrimSpace(out))
	if s, err := n3.status(); err != nil || s.State != "leaving" {
		t.Fatalf("n3 after its first leave: %+v %v", s.State, err)
	}
	// A stop of a node that is leaving is refused, and a restart of Warren
	// would leave the plugin running: the plugin is killed by the PID this
	// test recorded, and the supervisor starts it again.
	if err := w.kill(old); err != nil {
		t.Fatal(err)
	}
	fresh, _ := w.waitProgram(n3, wgLink, old)
	t.Logf("n3's plugin restarted while leaving: pid %d is now %d", old, fresh)
	// The restarted plugin comes up with its peers: its run reports a plan of
	// two peers (it has no handshake yet, neither answers). The report is
	// rate limited to one a minute.
	w.wait("n3's restarted plugin to report its two peers", func() bool {
		return w.latestRunLogged(n3, regexp.MustCompile(`handshake with 0 of 2 peers`))
	})
	w.ok(n1, "start", wgLink)
	w.ok(n2, "start", wgLink)
	// Both handshakes are done once the new run reports 2 of 2 (the plugin
	// reports a change at most once a minute).
	w.wait("n3's plugin to report handshakes with both", func() bool {
		return w.latestRunLogged(n3, regexp.MustCompile(`handshake with 2 of 2 peers`))
	})
	out, err = w.cli(n3, w.cliLimit(longWait), "mesh", "leave")
	if err != nil {
		t.Fatalf("the second leave: %v\n%s", err, out)
	}
	t.Logf("the second leave:\n%s", strings.TrimSpace(out))
	w.wait("n3 to have left", func() bool {
		s, err := n3.status()
		return err == nil && s.State == "no-mesh"
	})
	// The others drop n3's routes at once. (Their WireGuard peers for n3 go
	// after leftGrace, 10 minutes in the real plugin; that is a unit test of
	// the device manager.) A key that is not active has no name in the
	// status, so n3 is found by its key, and its route by the address it had
	// in step 1. What is left on the link is exactly the one route to the
	// node that stays; the tcp routes keep their last state and are not
	// looked at.
	waitAll("n3 left and its routes gone", []*member{n1, n2}, func(m *member, s daemon.Status) bool {
		left := false
		for _, p := range s.Peers {
			if p.Key == n3.key {
				left = p.Left
			}
		}
		if !left {
			return false
		}
		for _, r := range s.Routes {
			if r.Link == wgLink && r.Address == n3Routes[m.name] {
				return false
			}
		}
		rest := wgRoutes(s)
		return len(rest) == 1 && rest[0].Member == w.otherOf(m, n3)
	})
	done()

	// 6. Idle: no file changes once settled, the adverts included.
	done = step("6 idle")
	waitAll("n1 and n2 settled on the WireGuard link", []*member{n1, n2}, func(m *member, s daemon.Status) bool {
		return s.State == "active" && s.Links[wgLink].Up && onWireGuard(s, w.otherOf(m, n3))
	})
	w.idle(n1, n2)
	done()
}

// otherOf is the name of the member of the two that is not m.
func (w *world) otherOf(m, left *member) string {
	for _, o := range w.members {
		if o != m && o != left {
			return o.name
		}
	}
	return ""
}

// setup installs the first node and joins the other two, each by its own
// invite, over tcp. A port that was free when it was picked and is taken now
// comes back as errPortTaken.
func (w *world) setup() error {
	t := w.t
	t.Helper()
	n1 := w.newMember("n1")
	if out, err := w.install(n1); err != nil {
		return w.classify(fmt.Errorf("install n1: %v\n%s", err, out))
	}
	if err := w.settle(n1, "n1 active with both links up"); err != nil {
		return err
	}
	s, err := n1.status()
	if err != nil {
		return err
	}
	n1.key = s.Key
	for _, name := range []string{"n2", "n3"} {
		m := w.newMember(name)
		invite := filepath.Join(n1.home, "invite-"+name)
		if out, err := w.cli(n1, testwait.Scale(time.Minute), "mesh", "invite", "--link", "tcp", "--out", invite); err != nil {
			return fmt.Errorf("invite for %s: %v\n%s", name, err, out)
		}
		// n1 may change the node later (stop remotely), so it is granted
		// the admin policy at install.
		if out, err := w.install(m, "--grant", n1.key, "--join-file", invite); err != nil {
			return w.classify(fmt.Errorf("install %s: %v\n%s", name, err, out))
		}
		if err := w.settle(m, name+" active with both links up"); err != nil {
			return err
		}
		if s, err := m.status(); err != nil {
			return err
		} else {
			m.key = s.Key
		}
	}
	return nil
}

// settle waits for the node to be active in the mesh with tcp and the
// WireGuard link up, which only a node that holds its ports is.
func (w *world) settle(m *member, what string) error {
	cctx, cancel := context.WithTimeout(w.ctx, w.cliLimit(longWait))
	defer cancel()
	// testwait.Until stops at its own default timeout; this wait is the
	// longer one, so it asks again until the context ends.
	cond := func() bool {
		s, err := m.status()
		return err == nil && s.State == "active" && s.Links["tcp"].Up && s.Links[wgLink].Up
	}
	err := testwait.Until(cctx, cond)
	for errors.Is(err, testwait.ErrTimeout) {
		err = testwait.Until(cctx, cond)
	}
	if err != nil {
		return w.classify(fmt.Errorf("waiting for %s: %v", what, err))
	}
	return nil
}

// classify turns a failure into errPortTaken only when a program's own log
// says that one of the ports this test gave to that node is taken (portTaken)
// and the program's Link is not up on the node now. A busy port that the
// plugin recovered from by itself does not hide a later failure. The line that
// decided is in the error, so each retry shows why.
func (w *world) classify(err error) error {
	for _, m := range w.members {
		up := map[string]bool{}
		if s, serr := m.status(); serr == nil {
			for name, l := range s.Links {
				up[name] = l.Up
			}
		}
		for _, p := range []struct {
			program string
			port    int
		}{{"tcp", m.tcpPort}, {wgLink, m.wgPort}} {
			if up[p.program] {
				continue
			}
			files, _ := filepath.Glob(filepath.Join(m.state, meshName, "logs", p.program, "*.log"))
			for _, f := range files {
				raw, _ := os.ReadFile(f)
				for _, line := range strings.Split(string(raw), "\n") {
					if portTaken(line, p.port) {
						return fmt.Errorf("%w: %s on %s: %q (%v)", errPortTaken, p.program, m.name, strings.TrimSpace(line), err)
					}
				}
			}
		}
	}
	return err
}

// portTaken reports whether a program's log line says that the given port is
// taken: a refusal to bind ("address already in use", wireguard-go's and the
// operating system's wording) or the WireGuard plugin's own messages about a
// busy UDP port, and the line names exactly this port.
func portTaken(line string, port int) bool {
	busy := strings.Contains(line, "address already in use") || strings.Contains(line, "Only one usage of each socket address") ||
		strings.Contains(line, "UDP port busy") || strings.Contains(line, "cannot listen on UDP")
	if !busy {
		return false
	}
	return regexp.MustCompile(`(^|[^0-9])` + strconv.Itoa(port) + `([^0-9]|$)`).MatchString(line)
}

// checkListeners checks what the node's programs listen on: the tcp plugin on
// its own port (the TCP side), the WireGuard plugin on its own UDP port, and
// no program of the node on a port of a live mesh.
func (w *world) checkListeners(m *member) {
	t := w.t
	t.Helper()
	s, err := m.status()
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range s.Programs {
		if p.State != "running" || p.PID == 0 {
			continue
		}
		tcp, udp, err := listenPorts(p.PID)
		if err != nil {
			t.Fatalf("%s: the sockets of %s (pid %d): %v", m.name, p.Name, p.PID, err)
		}
		for _, port := range append(slices.Clone(tcp), udp...) {
			if liveMeshPort(port) {
				t.Fatalf("%s: %s listens on %d, a port of a live mesh", m.name, p.Name, port)
			}
		}
		switch p.Name {
		case "tcp":
			if !slices.Contains(tcp, m.tcpPort) {
				t.Fatalf("%s: tcp does not listen on its port %d (listening on %v)", m.name, m.tcpPort, tcp)
			}
		case wgLink:
			if !slices.Contains(udp, m.wgPort) {
				t.Fatalf("%s: %s is not bound to UDP %d (bound to %v)", m.name, wgLink, m.wgPort, udp)
			}
		}
	}
}

// checkTCPRoutes checks that every tcp route of m leads to the loopback
// address the other node was given.
func (w *world) checkTCPRoutes(m *member, s daemon.Status) {
	t := w.t
	t.Helper()
	n := 0
	for _, r := range s.Routes {
		if r.Link != "tcp" {
			continue
		}
		n++
		for _, o := range w.members {
			if o.name == r.Member && r.Address != fmt.Sprintf("127.0.0.1:%d", o.tcpPort) {
				t.Fatalf("%s: its tcp route to %s is %q, want 127.0.0.1:%d", m.name, o.name, r.Address, o.tcpPort)
			}
		}
	}
	if n == 0 {
		t.Fatalf("%s has no tcp route: %+v", m.name, s.Routes)
	}
}

// teardown stops a world that is given up: its supervisors, and what runs
// under its directory.
func (w *world) teardown() {
	for _, m := range w.members {
		w.stopSupervisor(m)
	}
	testproc.KillUnder(w.root)
}

// waitProgram waits for the node's Program to run with a PID that is not
// notPID, and returns it. With 0 it takes any running one.
func (w *world) waitProgram(m *member, program string, notPID int) (int, bool) {
	t := w.t
	t.Helper()
	var pid int
	w.wait(fmt.Sprintf("%s: %s running (not pid %d)", m.name, program, notPID), func() bool {
		s, err := m.status()
		if err != nil {
			return false
		}
		pid = pidOf(s, program)
		return pid > 0 && pid != notPID
	})
	return pid, pid > 0
}

// routesOn is the node's routes of one Link.
func routesOn(s daemon.Status, link string) []string {
	var out []string
	for _, r := range s.Routes {
		if r.Link == link {
			out = append(out, r.Member)
		}
	}
	return out
}

// wgRoutes is the node's routes on the WireGuard Link.
func wgRoutes(s daemon.Status) []mesh.Route {
	var out []mesh.Route
	for _, r := range s.Routes {
		if r.Link == wgLink {
			out = append(out, r)
		}
	}
	return out
}

// routesUpTo is the up routes to any of the named members.
func routesUpTo(s daemon.Status, names ...string) []string {
	var out []string
	for _, r := range s.Routes {
		if r.Status == "up" && slices.Contains(names, r.Member) {
			out = append(out, r.Link+":"+r.Member)
		}
	}
	return out
}

// routesUp reports whether the WireGuard route to every named member is up in
// the route states.
func routesUp(s daemon.Status, names ...string) bool {
	for _, name := range names {
		found := false
		for _, r := range s.Routes {
			found = found || (r.Link == wgLink && r.Member == name && r.Status == "up")
		}
		if !found {
			return false
		}
	}
	return true
}

// onWireGuard reports whether the node has a session with every named member
// and no up route to it on another Link that is itself up, so the session
// cannot be on another.
func onWireGuard(s daemon.Status, names ...string) bool {
	if !routesUp(s, names...) {
		return false
	}
	for _, name := range names {
		up := false
		for _, p := range s.Peers {
			up = up || (p.Name == name && p.Up)
		}
		if !up {
			return false
		}
		for _, r := range s.Routes {
			// A route of a Link that is down keeps its last state in the
			// list (tcp, once stopped), so only a Link that is up counts.
			if r.Member == name && r.Status == "up" && r.Link != wgLink && s.Links[r.Link].Up {
				return false
			}
		}
	}
	return true
}

// statusObjects reads the Status objects every signer has, from m's own view.
func (w *world) statusObjects(m *member) (objects []statusObject, err error) {
	raw, err := m.objects("Status")
	if err != nil {
		return nil, err
	}
	var doc struct{ Objects []statusObject }
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("%s: objects: %v", m.name, err)
	}
	return doc.Objects, nil
}

type statusObject struct {
	Digest string
	Seq    uint64
	Signer string
	Object struct {
		Metadata struct{ Name string }
		Body     struct{ State, Detail string }
	}
}

// guardStatus is the version (sequence number) and state of the lockout guard
// Status that m publishes about its latest guard, from m's own view.
func (w *world) guardStatus(m *member) (version, state, detail string, err error) {
	objs, err := w.statusObjects(m)
	if err != nil {
		return "", "", "", err
	}
	for _, o := range objs {
		if o.Signer == m.key && o.Object.Metadata.Name == "node.lockout-guard" {
			return fmt.Sprintf("seq %d", o.Seq), o.Object.Body.State, o.Object.Body.Detail, nil
		}
	}
	return "", "", "", nil
}

// adverts is, per signer, the version of every WireGuard advert that m's
// store view holds: its sequence number and digest.
func (w *world) adverts(m *member) (map[string]string, error) {
	objs, err := w.statusObjects(m)
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for _, o := range objs {
		if o.Object.Metadata.Name == "x.wireguard-netstack.endpoint" {
			out[o.Signer] = fmt.Sprintf("seq %d %s", o.Seq, o.Digest)
		}
	}
	return out, nil
}

// latestRunLogged reports whether the newest run of the plugin on m has logged
// a line that matches. Each run has a log file of its own, named after its
// instance, which a restart changes; the newest file is the newest run's.
func (w *world) latestRunLogged(m *member, text *regexp.Regexp) bool {
	files, _ := filepath.Glob(filepath.Join(m.state, meshName, "logs", wgLink, "*.log"))
	var newest string
	var at time.Time
	for _, f := range files {
		if fi, err := os.Stat(f); err == nil && (newest == "" || fi.ModTime().After(at)) {
			newest, at = f, fi.ModTime()
		}
	}
	if newest == "" {
		return false
	}
	raw, err := os.ReadFile(newest)
	return err == nil && text.Match(raw)
}

// echoService gives m a raw Service "echo" that is a listener of this test
// process: Warren connects to the listener for each stream that arrives, and
// the program directory gets a to/ socket for every echo on another node.
func (w *world) echoService(m *member) {
	t := w.t
	t.Helper()
	sock := filepath.Join(m.home, "echo.sock")
	l, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				_, _ = io.Copy(c, c)
			}()
		}
	}()
	doc := filepath.Join(m.home, "echo.yaml")
	write(t, doc, fmt.Sprintf(`kind: ExternalProgram
metadata: {name: echo}
spec: {}
---
kind: Service
metadata: {name: echo}
spec:
  program: echo
  inbound: raw
  listen: %s
  allow: ["echo@*"]
  reach: ["echo@*"]
  sockets: {to: true}
`, sock))
	w.ok(m, "apply", "-f", doc)
}

// stream sends bytes from the echo service of from to that of to, over the
// to/ socket Warren keeps for it, and expects them back. They cross the
// WireGuard link: it is the only one left.
func (w *world) stream(from *member, to string) {
	t := w.t
	t.Helper()
	sock := filepath.Join(from.runtime, meshName, "programs", "echo", "to", "echo@"+to+".sock")
	payload := make([]byte, 256<<10)
	rng := rand.New(rand.NewPCG(7, uint64(len(from.name+to))))
	for i := range payload {
		payload[i] = byte(rng.Uint32())
	}
	// Only "not there yet" is retried: the socket is not there, or nothing
	// answers on it, or the connection ends before a byte came back (the path
	// to the other node is not set up). An error after the first byte is
	// a failure of the transfer on the WireGuard path, not a thing to retry.
	var lastErr error
	met := false
	defer func() {
		if !met {
			t.Logf("the stream from %s to %s: the last error was %v", from.name, to, lastErr)
		}
	}()
	w.wait(fmt.Sprintf("a stream from %s to %s to carry %d bytes", from.name, to, len(payload)), func() bool {
		if _, err := os.Stat(sock); err != nil {
			lastErr = err
			return false
		}
		c, err := net.Dial("unix", sock)
		if err != nil {
			lastErr = err
			return false
		}
		defer c.Close()
		sent := make(chan error, 1)
		go func() {
			_, err := c.Write(payload)
			sent <- err
		}()
		got := make([]byte, len(payload))
		_ = c.SetReadDeadline(time.Now().Add(testwait.Scale(30 * time.Second))) // testwait:ok a read deadline, scaled, on a socket that is read to its end
		n, err := io.ReadFull(c, got)
		_ = c.Close() // ends the writer too, if it is still writing
		if werr := <-sent; err == nil && werr != nil {
			err = werr
		}
		if err != nil {
			lastErr = fmt.Errorf("after %d of %d bytes: %w", n, len(payload), err)
			if n > 0 {
				t.Fatalf("the stream from %s to %s broke in the middle of the transfer: %v", from.name, to, lastErr)
			}
			return false
		}
		if !bytes.Equal(got, payload) {
			t.Errorf("the stream from %s to %s returned other bytes", from.name, to)
		}
		return true
	})
	met = true
}

// idle checks that nothing but the two things the core does by design writes
// on the nodes for a window, once the files have stayed the same for
// settleQuiet. The two are the logs (the supervisor timestamps what a program
// prints) and the database: every sync poll that returns (every 25 s, per
// peer) saves the peer's clock measurement in it. So the database files are
// not compared, and what must not change is what they hold: no object gets a
// new version (the generation and the version count stay), and the adverts
// stay the same ones.
func (w *world) idle(nodes ...*member) {
	t := w.t
	t.Helper()
	var roots []string
	for _, m := range nodes {
		roots = append(roots, filepath.Join(m.state, meshName), filepath.Join(m.runtime, meshName))
	}
	allowed := func(path string) bool {
		for _, m := range nodes {
			base := filepath.Join(m.state, meshName)
			if strings.HasPrefix(path+"/", filepath.Join(base, "logs")+"/") {
				return true
			}
			switch path {
			case filepath.Join(base, "warren.db"), filepath.Join(base, "warren.db-wal"), filepath.Join(base, "warren.db-shm"):
				return true
			}
		}
		return false
	}
	prev, since := snapshot(t, roots...), time.Now()
	var churn []string
	settled := false
	defer func() {
		if !settled {
			t.Logf("the files that kept changing before the window (the last change seen):\n  %s", strings.Join(churn, "\n  "))
		}
	}()
	w.wait("the files to settle", func() bool {
		cur := snapshot(t, roots...)
		if got := changed(prev, cur, allowed); len(got) > 0 {
			churn = got
			prev, since = cur, time.Now()
			return false
		}
		return time.Since(since) >= settleQuiet
	})
	settled = true
	type held struct {
		generation uint64
		versions   int
		adverts    map[string]string
	}
	hold := func(m *member) held {
		s, err := m.status()
		if err != nil {
			t.Fatalf("%s: %v", m.name, err)
		}
		adverts, err := w.adverts(m)
		if err != nil {
			t.Fatalf("%s: %v", m.name, err)
		}
		return held{generation: s.Generation, versions: s.Store.Versions, adverts: adverts}
	}
	before := prev
	was := map[string]held{}
	for _, m := range nodes {
		was[m.name] = hold(m)
	}
	// A check that something does not happen is the one place a test waits
	// on the clock.
	time.Sleep(testwait.Scale(observeWindow)) // testwait:ok observing a quiet window: nothing to wait for but the passage of time
	if got := changed(before, snapshot(t, roots...), allowed); len(got) > 0 {
		t.Errorf("%d file(s) changed during idle (budget 0):\n  %s", len(got), strings.Join(got, "\n  "))
	}
	for _, m := range nodes {
		if got := hold(m); got.generation != was[m.name].generation || got.versions != was[m.name].versions || !maps.Equal(got.adverts, was[m.name].adverts) {
			t.Errorf("%s: the store changed during idle: %+v, was %+v", m.name, got, was[m.name])
		}
	}
	t.Logf("idle window %s: %d files compared", observeWindow, len(before))
}

// fileState is what a file's change would alter: a write changes the mtime,
// ctime or size, a replacement the inode.
type fileState struct {
	Ino          uint64
	Mtime, Ctime int64
	Size         int64
}

func snapshot(t *testing.T, roots ...string) map[string]fileState {
	t.Helper()
	snap := map[string]fileState{}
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

func changed(before, after map[string]fileState, allowed func(string) bool) []string {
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
