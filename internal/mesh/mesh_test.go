package mesh

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/admission"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/peer"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/internal/testwait"
	sdklink "github.com/warren-mesh/warren-mesh/sdk/link"
	"github.com/warren-mesh/warren-mesh/sdk/link/tcplink"
)

type tnode struct {
	*Node
	link *tcplink.Link
}

func quietLog() *slog.Logger {
	if os.Getenv("WARREN_TEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// startNode starts a node named name with a TCP link called "tcp".
func startNode(t *testing.T, ctx context.Context, name string) *tnode {
	t.Helper()
	root, err := os.MkdirTemp("/tmp", "wm")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	return openNode(t, ctx, name, filepath.Join(root, "s"), filepath.Join(root, "r"))
}

// admit, when set, is the admission plugins of the nodes opened after.
var admit func(ctx context.Context, c admission.Check) []admission.Verdict

func openNode(t *testing.T, ctx context.Context, name, state, runtime string) *tnode {
	t.Helper()
	return openNodeWith(t, ctx, name, state, runtime, nil)
}

// openNodeWith is openNode with the config changed by edit first.
func openNodeWith(t *testing.T, ctx context.Context, name, state, runtime string, edit func(*Config)) *tnode {
	t.Helper()
	cfg := Config{StateDir: state, RuntimeDir: runtime, Log: quietLog().With("node", name), Admit: admit}
	if edit != nil {
		edit(&cfg)
	}
	n, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.Close() })
	sock, err := n.AddLink(ctx, "tcp", "tcp", filepath.Join(runtime, "programs", "tcp"))
	if err != nil {
		t.Fatal(err)
	}
	l, err := tcplink.Listen(ctx, sock, name, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go l.Run(ctx)
	go n.Run(ctx)
	return &tnode{Node: n, link: l}
}

func (a *tnode) sees(b ...*tnode) {
	var rs []sdklink.Route
	for _, x := range b {
		rs = append(rs, sdklink.Route{Name: x.link.Client.Self.Name, Address: x.link.Address()})
	}
	a.link.Client.SetRoutes(rs)
}

func waitLink(t *testing.T, n *tnode) {
	t.Helper()
	testwait.For(t, "link up", func() bool { _, up := n.Links()["tcp"].Up(); return up })
}

func (n *tnode) knows(o *tnode) bool { return n.Engine().State().Members.Active(o.Self()) }

func program(scope, name string) object.Object {
	spec, _ := json.Marshal(map[string]any{"path": "/bin/true"})
	return object.Object{APIVersion: object.GroupWarren, Kind: object.KindProgram,
		Metadata: object.Metadata{Scope: scope, Name: name}, Spec: spec}
}

func TestJoinWithCodeAndChainSync(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b, c := startNode(t, ctx, "laptop"), startNode(t, ctx, "server"), startNode(t, ctx, "pi")
	a.sees(b)
	b.sees(a, c)
	c.sees(b)
	for _, n := range []*tnode{a, b, c} {
		waitLink(t, n)
	}
	if err := a.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	code, err := a.Invite("", "tcp", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Join(ctx, JoinOptions{Code: &code}); err != nil {
		t.Fatal(err)
	}
	if b.Name() != "server" || b.Mesh() != a.Mesh() || b.Mesh() == "" {
		t.Fatalf("b is %q in %q", b.Name(), b.Mesh())
	}
	code2, err := b.Invite("", "tcp", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Join(ctx, JoinOptions{Code: &code2}); err != nil {
		t.Fatal(err)
	}
	// a never talks to c; it learns of c through b.
	testwait.For(t, "a knows c", func() bool { return a.knows(c) && a.NameOf(c.Self()) == "pi" })
	testwait.For(t, "channels up", func() bool {
		return len(a.PeersUp()) == 1 && len(b.PeersUp()) == 2 && len(c.PeersUp()) == 1
	})
	v, err := c.Engine().Publish(program(c.Self(), "app"), false)
	if err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "c's object reaches a", func() bool {
		row, err := a.Store().Version(v.Key(), c.Self())
		return err == nil && row.Digest == v.Digest.String()
	})
}

func TestJoinRefusals(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b, x := startNode(t, ctx, "laptop"), startNode(t, ctx, "server"), startNode(t, ctx, "intruder")
	a.sees(b)
	b.sees(a)
	x.sees(a)
	for _, n := range []*tnode{a, b, x} {
		waitLink(t, n)
	}
	a.Init("laptop")
	code, _ := a.Invite("", "tcp", time.Minute)
	if err := b.Join(ctx, JoinOptions{Code: &code}); err != nil {
		t.Fatal(err)
	}
	if err := x.Join(ctx, JoinOptions{Code: &code, Wait: 3 * time.Second}); !errors.Is(err, ErrRefused) {
		t.Fatalf("a used code for another key: %v", err)
	}
	if err := x.Join(ctx, JoinOptions{Wait: 2 * time.Second}); err == nil {
		t.Fatal("joined without code or plugin")
	}
	bad := code
	bad.Inviter = b.Self()
	if err := x.Join(ctx, JoinOptions{Code: &bad, Wait: 3 * time.Second}); err == nil {
		t.Fatal("joined a node that is not the inviter")
	}
	other := code
	other.Mesh = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	if err := x.Join(ctx, JoinOptions{Code: &other, Wait: 3 * time.Second}); err == nil {
		t.Fatal("joined with an invite for another mesh")
	}
	named, _ := a.Invite("pi", "tcp", time.Minute)
	if err := x.Join(ctx, JoinOptions{Code: &named, Name: "notpi", Wait: 3 * time.Second}); !errors.Is(err, ErrRefused) {
		t.Fatalf("an invite for pi admitted notpi: %v", err)
	}
	if x.Mesh() != "" || a.knows(x) {
		t.Fatal("intruder got in")
	}
	// The same key may redeem its code again (a lost answer is retried):
	// the sponsor answers with the same proof.
	y := startNode(t, ctx, "late")
	y.sees(a)
	waitLink(t, y)
	code3, _ := a.Invite("", "tcp", time.Minute)
	via, err := a.admit(ctx, peer.JoinRequest{Key: y.Self(), Mesh: a.Mesh(), Name: "late", Secret: code3.Secret})
	if err != nil || via != "invite" {
		t.Fatalf("first admission: %q %v", via, err)
	}
	if _, err := a.Engine().Sponsor(y.Self(), "late", via); err != nil {
		t.Fatal(err)
	}
	if err := y.Join(ctx, JoinOptions{Code: &code3}); err != nil {
		t.Fatalf("retry: %v", err)
	}
	// Another key cannot use the retry path with the same name.
	if _, err := a.admit(ctx, peer.JoinRequest{Key: x.Self(), Mesh: a.Mesh(), Name: "late"}); err == nil {
		t.Fatal("another key was admitted under an admitted name without a code")
	}
}

func TestRestartKeepsMembershipAndReconnects(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	root, _ := os.MkdirTemp("/tmp", "wm")
	t.Cleanup(func() { os.RemoveAll(root) })
	actx, stopA := context.WithCancel(ctx)
	a, b := openNode(t, actx, "laptop", filepath.Join(root, "s"), filepath.Join(root, "r")), startNode(t, ctx, "server")
	a.sees(b)
	b.sees(a)
	waitLink(t, a)
	waitLink(t, b)
	a.Init("laptop")
	code, _ := a.Invite("", "tcp", time.Minute)
	if err := b.Join(ctx, JoinOptions{Code: &code}); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "channels", func() bool { return len(a.PeersUp()) == 1 && len(b.PeersUp()) == 1 })
	mesh, key := a.Mesh(), a.Self()
	stopA()
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "b sees a go", func() bool { return len(b.PeersUp()) == 0 })
	a2 := openNode(t, ctx, "laptop", filepath.Join(root, "s"), filepath.Join(root, "r"))
	if a2.Mesh() != mesh || a2.Self() != key || !a2.knows(b) || a2.Name() != "laptop" {
		t.Fatal("state not kept")
	}
	a2.sees(b)
	b.sees(a2)
	testwait.For(t, "channels again", func() bool { return len(a2.PeersUp()) == 1 && len(b.PeersUp()) == 1 })
}

func TestJoinRefusesTakenName(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b, c := startNode(t, ctx, "laptop"), startNode(t, ctx, "server"), startNode(t, ctx, "server")
	a.sees(b, c)
	b.sees(a)
	c.sees(a)
	for _, n := range []*tnode{a, b, c} {
		waitLink(t, n)
	}
	a.Init("laptop")
	code, _ := a.Invite("", "tcp", time.Minute)
	if err := b.Join(ctx, JoinOptions{Code: &code}); err != nil {
		t.Fatal(err)
	}
	code2, _ := a.Invite("", "tcp", time.Minute)
	if err := c.Join(ctx, JoinOptions{Code: &code2, Wait: 3 * time.Second}); err == nil {
		t.Fatal("a second node called server was admitted")
	}
	if err := c.Join(ctx, JoinOptions{Code: &code2, Name: "server2", Wait: 5 * time.Second}); err != nil {
		t.Fatalf("with another name: %v", err)
	}
}

func TestLeaveAcknowledgedThenWiped(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b := startNode(t, ctx, "laptop"), startNode(t, ctx, "server")
	a.sees(b)
	b.sees(a)
	waitLink(t, a)
	waitLink(t, b)
	a.Init("laptop")
	code, _ := a.Invite("", "tcp", time.Minute)
	if err := b.Join(ctx, JoinOptions{Code: &code}); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "channels", func() bool { return len(a.PeersUp()) == 1 && len(b.PeersUp()) == 1 })
	if err := b.Leave(ctx); err != nil {
		t.Fatal(err)
	}
	if ok, err := b.Engine().LeaveAcknowledged(); err != nil || !ok {
		t.Fatalf("no durable acknowledgement: %v %v", ok, err)
	}
	// The acknowledgement means a already stored the Leave.
	if !a.Engine().State().Members.Left(b.Self()) || a.knows(b) {
		t.Fatal("a acknowledged a Leave it does not hold")
	}
	testwait.For(t, "a drops the channel", func() bool { return len(a.PeersUp()) == 0 })
	state := b.cfg.StateDir
	if err := b.Wipe(); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"node.key", "warren.db", "journal.log"} {
		if _, err := os.Stat(filepath.Join(state, f)); err == nil {
			t.Fatalf("%s survived the wipe", f)
		}
	}
}

func TestLeaveWithoutPeersKeepsState(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b := startNode(t, ctx, "laptop"), startNode(t, ctx, "server")
	waitLink(t, a)
	a.Init("laptop")
	if err := a.Leave(ctx); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("a sole member's leave: %v", err)
	}
	if a.Departing() {
		t.Fatal("a sole member froze itself")
	}
	a.sees(b)
	b.sees(a)
	waitLink(t, b)
	code, _ := a.Invite("", "tcp", time.Minute)
	if err := b.Join(ctx, JoinOptions{Code: &code}); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "channels", func() bool { return len(a.PeersUp()) == 1 && len(b.PeersUp()) == 1 })
	// The only peer is unreachable: the Leave is signed but not
	// acknowledged, and the state stays for a later try.
	b.link.Client.SetRoutes(nil)
	testwait.For(t, "b has no routes", func() bool { return len(b.Routes()) == 0 })
	lctx, lc := context.WithTimeout(ctx, time.Second)
	defer lc()
	if err := b.Leave(lctx); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("a leave with no peer to acknowledge it: %v", err)
	}
	if ok, _ := b.Engine().LeaveAcknowledged(); ok || !b.Departing() {
		t.Fatal("unacknowledged leave was recorded as done, or publishing was not frozen")
	}
	if _, err := os.Stat(filepath.Join(b.cfg.StateDir, "node.key")); err != nil {
		t.Fatal("state was not kept")
	}
	// The peer comes back: the same Leave is acknowledged.
	b.sees(a)
	testwait.For(t, "b has a route", func() bool { return len(b.Routes()) == 1 })
	if err := b.Leave(ctx); err != nil {
		t.Fatalf("retry: %v", err)
	}
}

// A join without a code: the admission plugins on both sides vouch, and the
// joiner takes the mesh of the sponsor its own plugin accepted.
func TestJoinThroughAdmissionPluginsAlone(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var mu sync.Mutex
	var checks []admission.Check
	verdict := "accept"
	admit = func(_ context.Context, c admission.Check) []admission.Verdict {
		mu.Lock()
		defer mu.Unlock()
		checks = append(checks, c)
		return []admission.Verdict{{Verdict: verdict, Node: map[string]string{"in": c.Claim}[c.Direction]}}
	}
	defer func() { admit = nil }()
	a, b, x := startNode(t, ctx, "laptop"), startNode(t, ctx, "server"), startNode(t, ctx, "other")
	a.sees(b)
	b.sees(a)
	x.sees(a)
	for _, n := range []*tnode{a, b, x} {
		waitLink(t, n)
	}
	a.Init("laptop")
	if err := b.Join(ctx, JoinOptions{Wait: 5 * time.Second}); err != nil {
		t.Fatal(err)
	}
	if b.Mesh() != a.Mesh() || b.Name() != "server" {
		t.Fatalf("b is %q in %q", b.Name(), b.Mesh())
	}
	mu.Lock()
	var in, out *admission.Check
	for i := range checks {
		switch checks[i].Direction {
		case "in":
			in = &checks[i]
		case "out":
			out = &checks[i]
		}
	}
	mu.Unlock()
	if in == nil || in.Key != b.Self() || in.Claim != "server" || in.Component != "tcp" || in.Code != "none" {
		t.Fatalf("the sponsor's check: %+v", in)
	}
	if out == nil || out.Key != a.Self() || out.Component != "tcp" || out.Address != a.link.Address() {
		t.Fatalf("the joiner's check: %+v", out)
	}
	testwait.For(t, "channels", func() bool { return len(a.PeersUp()) == 1 && len(b.PeersUp()) == 1 })
	// A reject on either side wins.
	mu.Lock()
	verdict = "reject"
	mu.Unlock()
	if err := x.Join(ctx, JoinOptions{Wait: 2 * time.Second}); err == nil || x.Mesh() != "" {
		t.Fatalf("joined past a reject: %v", err)
	}
}

func TestRedialPlan(t *testing.T) {
	if back, now := redialPlan(false, time.Minute, 0); !now || back != time.Second {
		t.Fatalf("a long session redials at once: %v %v", back, now)
	}
	if _, now := redialPlan(true, time.Second, 0); !now {
		t.Fatal("a guard close redials at once")
	}
	back := time.Duration(0)
	for _, want := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second} {
		var now bool
		if back, now = redialPlan(false, 100*time.Millisecond, back); now || back != want {
			t.Fatalf("a young session: back %v now %v, want %v", back, now, want)
		}
	}
	if back, _ = redialPlan(false, time.Second, time.Minute); back != 30*time.Second {
		t.Fatalf("backoff cap: %v", back)
	}
}

// An admission refusal after the invite was presented must not bind it: the
// same invite then joins once admission relents.
func TestRefusedJoinLeavesBurrowInviteUnbound(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var mu sync.Mutex
	refuse := true
	admit = func(_ context.Context, c admission.Check) []admission.Verdict {
		mu.Lock()
		defer mu.Unlock()
		if c.Direction == "in" && refuse {
			return []admission.Verdict{{Verdict: "reject", Error: "closed"}}
		}
		return nil
	}
	defer func() { admit = nil }()
	a, b := startNode(t, ctx, "laptop"), startNode(t, ctx, "server")
	a.sees(b)
	b.sees(a)
	waitLink(t, a)
	waitLink(t, b)
	a.Init("laptop")
	secret := "burrow-secret-0123456789"
	code, _, err := a.BurrowInvite("", "tcp", secret)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Join(ctx, JoinOptions{Code: &code, Wait: 5 * time.Second}); err == nil {
		t.Fatal("joined past a reject")
	}
	if p, ok := a.BurrowRedemption(secret); !ok || p.UsedBy != "" {
		t.Fatalf("a refused join bound the invite: %+v %v", p, ok)
	}
	mu.Lock()
	refuse = false
	mu.Unlock()
	if err := b.Join(ctx, JoinOptions{Code: &code, Wait: 5 * time.Second}); err != nil {
		t.Fatalf("retry after admission relented: %v", err)
	}
	if p, _ := a.BurrowRedemption(secret); p.UsedBy != b.Self() {
		t.Fatalf("admitted join did not bind: %+v", p)
	}
}

// An invite is consumed once the sponsor signed the endorsement: a key whose
// endorsement was revoked cannot admit itself again with the same invite.
func TestRevokedKeyRefusedInvite(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b := startNode(t, ctx, "laptop"), startNode(t, ctx, "server")
	a.sees(b)
	b.sees(a)
	waitLink(t, a)
	waitLink(t, b)
	a.Init("laptop")
	code, err := a.Invite("", "tcp", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Join(ctx, JoinOptions{Code: &code, Wait: 5 * time.Second}); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "a knows b", func() bool { return a.knows(b) })
	revoke := object.Object{APIVersion: object.GroupWarren, Kind: object.KindEndorsement,
		Metadata: object.Metadata{Scope: a.Self(), Name: object.EndorsementName(b.Self(), "member")}}
	if _, err := a.Engine().Publish(revoke, true); err != nil {
		t.Fatal(err)
	}
	if a.knows(b) {
		t.Fatal("the revoke did not take")
	}
	// b presents the same secret again, as a fresh node with the same key
	// would: a direct request to the sponsor's admission.
	if _, err := a.admit(ctx, peer.JoinRequest{Key: b.Self(), Name: "server", Secret: code.Secret}); err == nil {
		t.Fatal("a revoked key was admitted again with its consumed invite")
	}
	if a.knows(b) {
		t.Fatal("a revoked key is a member again")
	}
}

// A sponsor whose link lists no routes keeps the joiner's own address as a
// route back to it, also after a restart.
func TestSponsorKeepsRouteBackToJoiner(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	root, err := os.MkdirTemp("/tmp", "wm") // short: the runtime dir holds unix sockets
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	actx, stopA := context.WithCancel(ctx)
	a := openNode(t, actx, "laptop", filepath.Join(root, "s"), filepath.Join(root, "r"))
	b := startNode(t, ctx, "server")
	waitLink(t, a)
	waitLink(t, b)
	if err := a.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	code, err := a.Invite("", "tcp", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Join(ctx, JoinOptions{Code: &code, KeepRoute: true}); err != nil {
		t.Fatal(err)
	}
	back := func(n *tnode) bool {
		id, addr, ok := n.RouteTo(b.Self())
		return ok && id == "tcp" && addr == b.link.Address()
	}
	// The route's key is learned by asking the address, so it takes a dial.
	testwait.For(t, "a route back to the joiner", func() bool { return back(a) })
	stopA()
	a.Close()
	a = openNode(t, ctx, "laptop", filepath.Join(root, "s"), filepath.Join(root, "r"))
	testwait.For(t, "route back after a restart", func() bool { return back(a) })
	testwait.For(t, "session up", func() bool { return len(a.PeersUp()) == 1 })
}

// joinedTrio makes a mesh of a (inits), b and c, both sponsored by a.
func joinedTrio(t *testing.T, ctx context.Context) (a, b, c *tnode) {
	t.Helper()
	a, b, c = startNode(t, ctx, "laptop"), startNode(t, ctx, "server"), startNode(t, ctx, "pi")
	for _, n := range []*tnode{a, b, c} {
		waitLink(t, n)
	}
	if err := a.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	for _, j := range []*tnode{b, c} {
		code, err := a.Invite("", "tcp", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if err := j.Join(ctx, JoinOptions{Code: &code}); err != nil {
			t.Fatal(err)
		}
	}
	a.sees(b, c)
	b.sees(a, c)
	c.sees(a, b)
	testwait.For(t, "everyone knows everyone", func() bool { return c.knows(b) && b.knows(c) && a.knows(b) && a.knows(c) })
	return a, b, c
}

func (n *Node) learnedAddresses() map[string]string {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := map[string]string{}
	for _, r := range n.learned {
		out[r.Name] = r.Address
	}
	return out
}

// A member that was admitted by another node cannot plant a route on a node
// by asking to join it again.
func TestMemberCannotPlantARoute(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b, c := joinedTrio(t, ctx)
	testwait.For(t, "a learned both", func() bool { return len(a.learnedAddresses()) == 2 })
	// c was admitted by a. b is a member too, and asks c to take a route.
	_ = b.peer.Join(ctx, b.Node.link("tcp").srv, c.link.Address(), c.Self(), a.Mesh(), "server", "", "127.0.0.1:9")
	time.Sleep(300 * time.Millisecond) // testwait:ok negative check: nothing may change
	if got := c.learnedAddresses(); len(got) != 0 {
		t.Fatalf("c, which sponsored nobody, kept routes: %v", got)
	}
	// a admitted b: asking a again (a lost answer) is accepted and moves the route.
	// (The joiner's own engine refuses the answer, being in the mesh already.)
	_ = b.peer.Join(ctx, b.Node.link("tcp").srv, a.link.Address(), a.Self(), a.Mesh(), "server", "", "127.0.0.1:7")
	testwait.For(t, "a moved its own joiner's route", func() bool { return a.learnedAddresses()["server"] == "127.0.0.1:7" })
}

// A learned address that is already another node's plugin route is not kept.
func TestLearnedRouteDoesNotTakeAnotherRoute(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b, c := joinedTrio(t, ctx)
	testwait.For(t, "a learned both", func() bool { return len(a.learnedAddresses()) == 2 })
	testwait.For(t, "plugin route", func() bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		return a.reported[routeKey{"tcp", c.link.Address()}]
	})
	_ = b.peer.Join(ctx, b.Node.link("tcp").srv, a.link.Address(), a.Self(), a.Mesh(), "server", "", c.link.Address())
	time.Sleep(300 * time.Millisecond) // testwait:ok negative check: nothing may change
	if got := a.learnedAddresses()["server"]; got != b.link.Address() {
		t.Fatalf("b's learned route was moved onto pi's address: %q", got)
	}
}

// A learned route that leads to a different key than the one it was learned
// for is dropped, and it never carries the joiner's key before it answers.
func TestLearnedRouteWithAnotherKeyIsDropped(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b, _ := joinedTrio(t, ctx)
	testwait.For(t, "a learned both", func() bool { return len(a.learnedAddresses()) == 2 })
	// The address b gave now belongs to another node.
	d := startNode(t, ctx, "other")
	waitLink(t, d)
	a.learnMu.Lock() // as every writer of the list does: a dial's write-back would undo this
	a.mu.Lock()
	for i := range a.learned {
		if a.learned[i].Name == "server" {
			a.learned[i].Address = d.link.Address()
		}
	}
	a.mu.Unlock()
	a.learnMu.Unlock()
	a.setRoutes("tcp", nil)
	a.mu.Lock()
	st := a.routes[routeKey{"tcp", d.link.Address()}]
	pre := st != nil && st.key == b.Self()
	a.mu.Unlock()
	if pre {
		t.Fatal("a learned route was given the joiner's key before it answered")
	}
	testwait.For(t, "the learned entry dropped", func() bool { _, ok := a.learnedAddresses()["server"]; return !ok })
}

// Learned routes of nodes that are no longer members go at startup, and a
// replaced route leaves the table at once.
func TestLearnedRoutesFollowMembership(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	root, err := os.MkdirTemp("/tmp", "wm") // short: the runtime dir holds unix sockets
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	actx, stopA := context.WithCancel(ctx)
	a := openNode(t, actx, "laptop", filepath.Join(root, "s"), filepath.Join(root, "r"))
	b := startNode(t, ctx, "server")
	waitLink(t, a)
	waitLink(t, b)
	if err := a.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	code, err := a.Invite("", "tcp", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Join(ctx, JoinOptions{Code: &code}); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "learned", func() bool { return len(a.learnedAddresses()) == 1 })
	// b moves: the same key gives a new address.
	_ = b.peer.Join(ctx, b.Node.link("tcp").srv, a.link.Address(), a.Self(), a.Mesh(), "server", "", "127.0.0.1:9")
	testwait.For(t, "the new address", func() bool { return a.learnedAddresses()["server"] == "127.0.0.1:9" })
	a.mu.Lock()
	_, stale := a.routes[routeKey{"tcp", b.link.Address()}]
	a.mu.Unlock()
	if stale {
		t.Fatal("the replaced route is still in the table")
	}
	// A stranger's entry in the store goes at the next start.
	stopA()
	a.Close()
	raw, _ := json.Marshal([]learnedRoute{{Link: "tcp", Address: "127.0.0.1:10", Key: "ed25519:stranger", Name: "ghost"}, {Link: "tcp", Address: "127.0.0.1:9", Key: b.Self(), Name: "server"}})
	self := a.Self()
	db, err := store.Open(filepath.Join(root, "s"), store.Options{Self: self, Now: time.Now})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Commit(&store.Mutation{Meta: map[string]string{learnedRouteMeta: string(raw)}}); err != nil {
		t.Fatal(err)
	}
	db.Close()
	a = openNode(t, ctx, "laptop", filepath.Join(root, "s"), filepath.Join(root, "r"))
	if got := a.learnedAddresses(); len(got) != 1 || got["server"] != "127.0.0.1:9" {
		t.Fatalf("after a restart: %v", got)
	}
	a.mu.Lock()
	_, ghost := a.routes[routeKey{"tcp", "127.0.0.1:10"}]
	a.mu.Unlock()
	a.setRoutes("tcp", nil)
	a.mu.Lock()
	_, ghost2 := a.routes[routeKey{"tcp", "127.0.0.1:10"}]
	a.mu.Unlock()
	if ghost || ghost2 {
		t.Fatal("a route to a stranger is in the table")
	}
}

// A corrupt or oversized saved value does not stop the node: bad entries are
// dropped.
func TestLearnedRoutesLoadTolerantly(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	root, err := os.MkdirTemp("/tmp", "wm") // short: the runtime dir holds unix sockets
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	a := openNode(t, ctx, "laptop", filepath.Join(root, "s"), filepath.Join(root, "r"))
	self := a.Self()
	a.Close()
	for _, value := range []string{"{not json", `[{"Link":"tcp","Address":"no port","Key":"k","Name":"x"}]`} {
		db, err := store.Open(filepath.Join(root, "s"), store.Options{Self: self, Now: time.Now})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Commit(&store.Mutation{Meta: map[string]string{learnedRouteMeta: value}}); err != nil {
			t.Fatal(err)
		}
		db.Close()
		n, err := Open(Config{StateDir: filepath.Join(root, "s"), RuntimeDir: filepath.Join(root, "r"), Log: quietLog()})
		if err != nil {
			t.Fatalf("%q stopped the node: %v", value, err)
		}
		if len(n.learned) != 0 {
			t.Fatalf("%q kept %v", value, n.learned)
		}
		n.Close()
	}
}

// moveLearned points the learned route of the node called name at address and
// makes the table claim that key answered there, as if it had earlier.
func moveLearned(a *tnode, name, address, key string) routeKey {
	a.learnMu.Lock() // as every writer of the list does: a dial's write-back would undo this
	defer a.learnMu.Unlock()
	a.mu.Lock()
	defer a.mu.Unlock()
	for i := range a.learned {
		if a.learned[i].Name == name {
			old := routeKey{a.learned[i].Link, a.learned[i].Address}
			delete(a.routes, old)
			a.learned[i].Address = address
		}
	}
	k := routeKey{"tcp", address}
	a.routes[k] = &routeState{name: name, key: key}
	return k
}

// A learned route that answered once is asked again after a failed dial: the
// node moved away and another one took its address.
func TestLearnedRouteIsIdentifiedAgainAfterAFailedDial(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a := startNode(t, ctx, "laptop")
	bctx, stopB := context.WithCancel(ctx)
	b := startNode(t, bctx, "server")
	waitLink(t, a)
	waitLink(t, b)
	if err := a.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	code, err := a.Invite("", "tcp", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Join(ctx, JoinOptions{Code: &code}); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "learned", func() bool { return len(a.learnedAddresses()) == 1 })
	stopB()
	b.Close()
	testwait.For(t, "session gone", func() bool { return len(a.PeersUp()) == 0 })
	d := startNode(t, ctx, "other")
	waitLink(t, d)
	moveLearned(a, "server", d.link.Address(), b.Self())
	testwait.For(t, "the route asked again and dropped", func() bool { _, ok := a.learnedAddresses()["server"]; return !ok })
}

// A learned route that leads back to this node is dropped.
func TestLearnedRouteThatIsSelfIsDropped(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, _, _ := joinedTrio(t, ctx)
	testwait.For(t, "a learned both", func() bool { return len(a.learnedAddresses()) == 2 })
	k := moveLearned(a, "server", a.link.Address(), "")
	testwait.For(t, "a route to itself dropped", func() bool { _, ok := a.learnedAddresses()["server"]; return !ok })
	a.mu.Lock()
	_, there := a.routes[k]
	a.mu.Unlock()
	if there {
		t.Fatal("the route to itself is still in the table")
	}
}

// openNodeAt is openNode with the link listening on address.
func openNodeAt(t *testing.T, ctx context.Context, name, state, runtime, address string) *tnode {
	t.Helper()
	n, err := Open(Config{StateDir: state, RuntimeDir: runtime, Log: quietLog().With("node", name)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.Close() })
	sock, err := n.AddLink(ctx, "tcp", "tcp", filepath.Join(runtime, "programs", "tcp"))
	if err != nil {
		t.Fatal(err)
	}
	l, err := tcplink.Listen(ctx, sock, name, address)
	if err != nil {
		t.Fatal(err)
	}
	go l.Run(ctx)
	go n.Run(ctx)
	return &tnode{Node: n, link: l}
}

// A learned joiner that is offline for much longer than any probing count
// keeps its route: only an answer from another key or from this node itself
// drops one. The sponsor restarts meanwhile (so the route starts without a
// key and every round fails at Identify); when the joiner is back, the
// sponsor reaches it again.
func TestLearnedRouteSurvivesALongOutage(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	root, err := os.MkdirTemp("/tmp", "wm") // short: the runtime dirs hold unix sockets
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	as, ar := filepath.Join(root, "a", "s"), filepath.Join(root, "a", "r")
	bs, br := filepath.Join(root, "b", "s"), filepath.Join(root, "b", "r")
	actx, stopA := context.WithCancel(ctx)
	a := openNode(t, actx, "laptop", as, ar)
	bctx, stopB := context.WithCancel(ctx)
	b := openNode(t, bctx, "server", bs, br)
	waitLink(t, a)
	waitLink(t, b)
	if err := a.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	code, err := a.Invite("", "tcp", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Join(ctx, JoinOptions{Code: &code}); err != nil {
		t.Fatal(err)
	}
	address := b.link.Address()
	testwait.For(t, "learned", func() bool { return a.learnedAddresses()["server"] == address })
	testwait.For(t, "session", func() bool { return len(a.PeersUp()) == 1 })
	stopB()
	b.Close()
	stopA()
	a.Close()
	a = openNode(t, ctx, "laptop", as, ar)
	k := routeKey{"tcp", address}
	testwait.For(t, "the route after the restart", func() bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		st := a.routes[k]
		return st != nil && st.key == ""
	})
	for range 12 { // far more failed rounds than any count would allow
		a.dialPeer(ctx, k)
	}
	if got := a.learnedAddresses()["server"]; got != address {
		t.Fatalf("the route to a joiner that was only offline is %q", got)
	}
	b2ctx, stopB2 := context.WithCancel(ctx)
	defer stopB2()
	b2 := openNodeAt(t, b2ctx, "server", bs, br, address)
	// The rounds are backed off by now; dial as they would when they come due.
	testwait.For(t, "the sponsor reaches the joiner again", func() bool {
		if slices.Contains(a.PeersUp(), b2.Self()) {
			return true
		}
		go a.dialPeer(ctx, k)
		return false
	})
}

// trioWithStoppedC makes a mesh of a, b and c, all joined and connected,
// then stops c and waits until a has no session with it.
func trioWithStoppedC(t *testing.T, ctx context.Context) (a, b, c *tnode) {
	t.Helper()
	a, b = startNode(t, ctx, "laptop"), startNode(t, ctx, "server")
	cctx, stopC := context.WithCancel(ctx)
	c = startNode(t, cctx, "pi")
	for _, n := range []*tnode{a, b, c} {
		waitLink(t, n)
	}
	if err := a.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	for _, j := range []*tnode{b, c} {
		code, err := a.Invite("", "tcp", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if err := j.Join(ctx, JoinOptions{Code: &code}); err != nil {
			t.Fatal(err)
		}
	}
	testwait.For(t, "sessions", func() bool { return len(a.PeersUp()) == 2 })
	stopC()
	c.Close()
	testwait.For(t, "c's session gone", func() bool { return !slices.Contains(a.PeersUp(), c.Self()) })
	return a, b, c
}

// A dial that just fails to connect to a member leaves the route's key and
// its member backoff alone.
func TestFailedDialKeepsKeyAndMemberBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, _, c := trioWithStoppedC(t, ctx)
	k := routeKey{"tcp", c.link.Address()}
	a.dialPeer(ctx, k)
	a.mu.Lock()
	st := a.routes[k]
	key, status, back := st.key, st.status, st.back
	a.mu.Unlock()
	// (The node's own rounds failed before this one, so the backoff has grown
	// from a second; the other class starts at 30 s.)
	if key != c.Self() || status != "not member" || back >= 30*time.Second {
		t.Fatalf("after a failed dial: key %q (want c's), status %q, backoff %v", key, status, back)
	}
}

// A join that is admitted while another one waits for the learn lock is not
// judged against the view from before it.
func TestLearnRouteReadsTheViewUnderTheLock(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b, _ := joinedTrio(t, ctx)
	testwait.For(t, "a learned both", func() bool { return len(a.learnedAddresses()) == 2 })
	e := startNode(t, ctx, "extra")
	waitLink(t, e)
	var armed atomic.Bool
	armed.Store(true)
	hook := func() {
		if !armed.CompareAndSwap(true, false) {
			return
		}
		// While the first learn is between its checks and its lock, another
		// node joins and has its route saved.
		code, err := a.Invite("", "tcp", time.Minute)
		if err != nil {
			t.Error(err)
			return
		}
		if err := e.Join(ctx, JoinOptions{Code: &code}); err != nil {
			t.Error(err)
		}
		testwait.For(t, "extra's route", func() bool { return a.learnedAddresses()["extra"] == e.link.Address() })
	}
	a.beforeLearnLock.Store(&hook)
	a.learnRoute(context.WithValue(ctx, linkCtx{}, [2]string{"tcp", "tcp"}),
		peer.JoinRequest{Key: b.Self(), Name: "server", Advertised: "127.0.0.1:7"})
	if got := a.learnedAddresses(); got["extra"] != e.link.Address() || got["server"] != "127.0.0.1:7" {
		t.Fatalf("learned routes: %v", got)
	}
}

// Learned routes follow the Link objects: KeepLinks forgets the entries of a
// Link that has no object, and keeps those of a Link that has one (whether or
// not its program runs), also for entries that were saved before a restart.
func TestKeepLinksForgetsDeletedLinks(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, _, _ := joinedTrio(t, ctx)
	testwait.For(t, "a learned both", func() bool { return len(a.learnedAddresses()) == 2 })
	a.KeepLinks(map[string]bool{"tcp": true, "other": true})
	if len(a.learnedAddresses()) != 2 {
		t.Fatal("entries of an existing Link were forgotten")
	}
	a.KeepLinks(map[string]bool{"other": true}) // the Link object was deleted
	if got := a.learnedAddresses(); len(got) != 0 {
		t.Fatalf("entries of a deleted Link are still there: %v", got)
	}
}

// A Link deleted while the node was stopped: the entries are loaded at Open and
// forgotten, durably, at the first reconcile.
func TestKeepLinksAfterARestart(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	root, err := os.MkdirTemp("/tmp", "wm") // short: the runtime dir holds unix sockets
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	actx, stopA := context.WithCancel(ctx)
	a := openNode(t, actx, "laptop", filepath.Join(root, "s"), filepath.Join(root, "r"))
	b := startNode(t, ctx, "server")
	waitLink(t, a)
	waitLink(t, b)
	if err := a.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	code, err := a.Invite("", "tcp", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Join(ctx, JoinOptions{Code: &code}); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "learned", func() bool { return len(a.learnedAddresses()) == 1 })
	stopA()
	a.Close()
	a = openNode(t, ctx, "laptop", filepath.Join(root, "s"), filepath.Join(root, "r"))
	if len(a.learnedAddresses()) != 1 {
		t.Fatal("the entry was not loaded")
	}
	a.KeepLinks(map[string]bool{})
	if len(a.learnedAddresses()) != 0 {
		t.Fatal("the entry of a Link that has no object survived the first reconcile")
	}
	a.Close()
	n, err := Open(Config{StateDir: filepath.Join(root, "s"), RuntimeDir: filepath.Join(root, "r"), Log: quietLog()})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	if len(n.learned) != 0 {
		t.Fatal("the forgetting was not saved")
	}
}

// A dead member's entry at an address does not keep a new joiner from it.
func TestStaleEntryDoesNotBlockANewJoiner(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, _, _ := joinedTrio(t, ctx)
	e := startNode(t, ctx, "extra")
	waitLink(t, e)
	a.learnMu.Lock()
	a.mu.Lock()
	a.learned = append(a.learned, learnedRoute{Link: "tcp", Address: e.link.Address(), Key: "ed25519:ghost", Name: "ghost"})
	a.mu.Unlock()
	a.learnMu.Unlock()
	code, err := a.Invite("", "tcp", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Join(ctx, JoinOptions{Code: &code}); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "the new joiner's route", func() bool { return a.learnedAddresses()["extra"] == e.link.Address() })
}

// lockedBuffer is a log sink that can be read while the node writes to it.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// The same join again (a lost answer retried) saves nothing and logs nothing.
func TestIdenticalRejoinChangesNothing(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	root, err := os.MkdirTemp("/tmp", "wm") // short: the runtime dir holds unix sockets
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	var logs lockedBuffer
	a := openNodeWith(t, ctx, "laptop", filepath.Join(root, "s"), filepath.Join(root, "r"), func(c *Config) {
		c.Log = slog.New(slog.NewTextHandler(&logs, nil))
	})
	b := startNode(t, ctx, "server")
	waitLink(t, a)
	waitLink(t, b)
	if err := a.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	code, err := a.Invite("", "tcp", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Join(ctx, JoinOptions{Code: &code}); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "learned", func() bool { return a.learnedAddresses()["server"] == b.link.Address() })
	testwait.For(t, "the route proven by a dial", func() bool { // the proof is saved once; wait for it
		a.mu.Lock()
		defer a.mu.Unlock()
		return len(a.learned) == 1 && a.learned[0].Proven
	})
	saved, _, err := a.db.Meta(learnedRouteMeta)
	if err != nil {
		t.Fatal(err)
	}
	logged := logs.String()
	for range 3 {
		// The joiner's own engine refuses the answer (it is in the mesh already).
		_ = b.peer.Join(ctx, b.Node.link("tcp").srv, a.link.Address(), a.Self(), a.Mesh(), "server", "", b.link.Address())
	}
	time.Sleep(300 * time.Millisecond) // testwait:ok negative check: nothing may change
	if again, _, _ := a.db.Meta(learnedRouteMeta); again != saved {
		t.Fatalf("the saved routes changed: %s", again)
	}
	for _, line := range strings.Split(logs.String()[len(logged):], "\n") {
		if strings.Contains(line, "route back") || strings.Contains(line, "admitting") || strings.Contains(line, "WARN") {
			t.Fatalf("a re-join logged: %s", line)
		}
	}
}

// Two nodes that joined through the same sponsor, on a link that reports
// no routes, reach each other through the routes the sponsor shares: each
// keeps the other's address from the node that admitted it.
func TestMembersShareTheRoutesTheyLearned(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b, c := startNode(t, ctx, "laptop"), startNode(t, ctx, "server"), startNode(t, ctx, "pi")
	for _, n := range []*tnode{a, b, c} {
		waitLink(t, n)
	}
	if err := a.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	for _, j := range []*tnode{b, c} {
		code, err := a.Invite("", "tcp", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if err := j.Join(ctx, JoinOptions{Code: &code, KeepRoute: true}); err != nil {
			t.Fatal(err)
		}
	}
	reaches := func(from, to *tnode) bool {
		id, addr, ok := from.RouteTo(to.Self())
		if !ok || id != "tcp" || addr != to.link.Address() {
			return false
		}
		return slices.Contains(from.PeersUp(), to.Self())
	}
	testwait.For(t, "server and pi reach each other", func() bool { return reaches(b, c) && reaches(c, b) })
	b.mu.Lock()
	var got []learnedRoute
	got = append(got, b.learned...)
	b.mu.Unlock()
	if len(got) != 1 || got[0].Key != c.Self() || got[0].Via != a.Self() {
		t.Fatalf("server's learned routes: %+v", got)
	}
	// The sponsor's own routes are its own, not shared back to it.
	a.mu.Lock()
	for _, r := range a.learned {
		if r.Via != "" {
			t.Errorf("the sponsor kept a shared route: %+v", r)
		}
	}
	a.mu.Unlock()
}

// A member shares only routes to nodes it admitted, so a route to node K
// given by a member that did not admit K is not kept.
func TestSharedRouteNeedsTheAdmitter(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b, c := joinedTrio(t, ctx)
	// b did not admit c: its word on c's address is not taken.
	c.learnShared(b.Self(), []peer.SharedRoute{{Link: "tcp", Address: "127.0.0.1:9", Key: a.Self(), Name: "laptop"}})
	b.learnShared(c.Self(), []peer.SharedRoute{{Link: "tcp", Address: "127.0.0.1:9", Key: a.Self(), Name: "laptop"}})
	for _, n := range []*tnode{b, c} {
		n.mu.Lock()
		for _, r := range n.learned {
			if r.Address == "127.0.0.1:9" {
				t.Errorf("%s kept a route from a member that did not admit its node: %+v", n.Name(), r)
			}
		}
		n.mu.Unlock()
	}
	// a admitted b: a's word is taken, on a link the receiver has.
	c.learnShared(a.Self(), []peer.SharedRoute{{Link: "nope", Address: "127.0.0.1:8", Key: b.Self(), Name: "server"},
		{Link: "tcp", Address: "127.0.0.1:7", Key: b.Self(), Name: "server"}})
	if got := c.learnedAddresses()["server"]; got != "127.0.0.1:7" {
		t.Fatalf("pi's route to server from its admitter: %q", got)
	}
}

// A node that asked its sponsor for routes before another node joined learns
// the newcomer's route when the member view changes, not five minutes later.
func TestRoutesAreSharedAgainWhenAMemberJoins(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b, c := startNode(t, ctx, "laptop"), startNode(t, ctx, "server"), startNode(t, ctx, "pi")
	for _, n := range []*tnode{a, b, c} {
		waitLink(t, n)
	}
	if err := a.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	join := func(j *tnode) {
		code, err := a.Invite("", "tcp", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if err := j.Join(ctx, JoinOptions{Code: &code, KeepRoute: true}); err != nil {
			t.Fatal(err)
		}
	}
	join(b)
	testwait.For(t, "server to ask the laptop", func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		_, ok := b.asked[a.Self()]
		return ok
	})
	join(c)
	testwait.For(t, "server to learn pi's route", func() bool {
		_, ok := b.learnedAddresses()["pi"]
		return ok
	})
}
