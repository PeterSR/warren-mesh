// Package daemon is `warren node run`: one node of one mesh. Its reconciler makes
// the node's committed objects true (program directories, role sockets, the
// supervisor's desired set), and its control API is how the local operator
// reads and changes those objects. It starts no process itself: programs are
// run by the registered supervisor.
package daemon

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/admission"
	"github.com/warren-mesh/warren-mesh/internal/mesh"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/internal/supapi"
	"github.com/warren-mesh/warren-mesh/internal/svc"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/joined"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

// Config of a daemon. Both directories belong to one mesh: `<state>/<mesh>`
// and `<runtime>/<mesh>`.
type Config struct {
	StateDir          string
	RuntimeDir        string
	Mesh              string
	Seed              *supervisor.Seed
	Launch            string
	Store             store.Options
	EnableTestUpgrade bool
	TestUpgradeFault  func(string)
	SupervisorConn    net.Conn
	// Guard overrides the lockout guard windows (tests).
	Guard receive.GuardOptions
	// RolloutPoll overrides how often Rollout health is evaluated (tests).
	RolloutPoll time.Duration
	// LoopTick and FullEvery override the loop's pace and the ticks between
	// full passes (tests); see fullpass.go.
	LoopTick  time.Duration
	FullEvery int
	Log       *slog.Logger
	// Level, if set, follows the committed Node object's logLevel.
	Level *slog.LevelVar
	// LibDir is the machine's content-addressed artifact store, shared by
	// every mesh. Default: <state>/lib.
	LibDir string
}

// Daemon is a running node.
type Daemon struct {
	cfg       Config
	log       *slog.Logger
	node      *mesh.Node
	adm       *admission.Hub
	sup       *supapi.Server
	managed   *managed
	svc       *svc.Registry
	ctx       context.Context
	stop      context.CancelFunc // ends the daemon (after leaving)
	heartbeat atomic.Int64

	// committedRow replaces the store's committed-row read when set (a test
	// seam for injecting store faults).
	committedRow atomic.Pointer[func(key string) (*store.Committed, error)]

	// follows counts the open remote log follows per caller.
	followMu sync.Mutex
	follows  map[string]int

	// changeMu serializes local changes from checking the resulting object
	// set to committing it, so two concurrent applies cannot each pass a
	// check the other would have failed.
	changeMu sync.Mutex
	// afterCheck, for tests, runs between the check and the commit.
	afterCheck func()
	// flushFailed is the last failure of each staged object (changeMu).
	flushFailed map[string]string
	// stagedBad is the last parse failure of each unreadable staged row.
	stagedBad sync.Map
	// afterCommit, for tests, runs after Apply's commits.
	afterCommit func()

	localMu       sync.Mutex
	listenLocal   map[string]bool   // raw Service -> its listen was applied locally
	listenProgram map[string]string // raw Service -> its program

	instanceMu sync.Mutex
	// instanceLaunch is every known instance's launch nonce, by program and
	// instance: registered, or reported and not ended (instances.go).
	instanceLaunch map[string]map[string]string
	// instanceLive is, by program, the instances the latest status report
	// listed for it as not ended; instancePending are the registered
	// ones no report has listed yet ("program/instance"). Secret rotations
	// are written only into these: an instance the supervisor no longer
	// reports (its ended report was dropped or ignored) gets none.
	instanceLive    map[string]map[string]bool
	instancePending map[string]bool
	// instancesSwept is set once the first status report has removed the
	// instance directories that a previous run left behind.
	instancesSwept bool
	// stateSwept is set once a status report has swept retired program
	// state directories (instanceMu).
	stateSwept bool

	// stateMu serializes the program state directories (program_state.go):
	// making and checking one, retiring one, and the sweep. delGen is the
	// newest generation scanned for deleted Programs; it is in memory only.
	// Lock order: instanceMu, then stateMu.
	stateMu sync.Mutex
	delGen  uint64

	// secrets is the delivery state of Program secrets (secrets.go).
	secrets secretBook
	// secretMu serializes sealing this node's own Secrets; sealErrors is
	// the last reseal error per Secret, so each is logged once.
	secretMu   sync.Mutex
	sealErrors map[string]string

	noteMu         sync.Mutex // guards linkNotes
	linkNotes      map[string]string
	recMu          sync.Mutex // one reconcile at a time
	run            running    // what the reconciler has made, guarded by recMu
	prunedChildren bool
	seen           string // fingerprint of the object set last reconciled (with passKey)
	frozen         bool   // the roles were closed for good: no more reconciling

	// leftInstances are the programs whose directory held an instance
	// directory before the first reconcile pass: what a previous run left
	// (recMu).
	leftInstances map[string]bool

	dists distState // Distribution apply, bundles and artifacts (distributions.go)

	// recGen is the generation the last reconcile pass reflected; problems
	// are the roles and objects that pass could not carry out (d.mu).
	recGen atomic.Uint64
	// passEpoch moves every fullEvery ticks of the loop and is part of every
	// change-detection key (fullpass.go); lastFull is the loop's own.
	passEpoch atomic.Uint64
	lastFull  time.Time
	problems  map[string]bool

	// lifeMu guards closing; wg counts every goroutine and request the
	// daemon started that can use the store. Close refuses new ones, ends
	// them all and waits for them before it closes the store.
	lifeMu    sync.Mutex
	closing   bool
	wg        sync.WaitGroup
	closeOnce sync.Once
	// inflight counts requests inside their handler. It drops before the
	// request's wg.Done, so once Close has returned it is zero exactly when
	// Close waited for every handler.
	inflight atomic.Int64

	mu       sync.Mutex
	programs map[string]program // the reconciled programs, for status
	pub      map[string]published
	summary  string
	wiped    bool
	// programsRead is set once a reconcile pass has set programs (mu).
	programsRead bool
}

// Run runs a node until ctx ends or the node has left its mesh.
func Run(ctx context.Context, cfg Config) error {
	d, err := Start(ctx, cfg)
	if err != nil {
		return err
	}
	<-d.ctx.Done()
	d.Close()
	return nil
}

// Start starts a node and returns once its sockets are up.
func Start(ctx context.Context, cfg Config) (*Daemon, error) {
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	if err := checkLayout(cfg.RuntimeDir); err != nil {
		return nil, err
	}
	// The runtime directory and its base are private to this user. A
	// fallback under /tmp could have been made by anyone.
	if err := fsutil.MkdirPrivateRuntime(cfg.RuntimeDir); err != nil {
		return nil, err
	}
	m, err := newManaged(&cfg)
	if err != nil {
		return nil, err
	}
	hold := ""
	if m != nil && m.candidate {
		hold = "self-update"
	}
	if m != nil {
		if err := os.MkdirAll(filepath.Join(cfg.RuntimeDir, "programs", "warren", svc.Instance), 0700); err != nil {
			return nil, err
		}
	}
	hub := admission.NewHub()
	n, err := mesh.Open(mesh.Config{StateDir: cfg.StateDir, RuntimeDir: cfg.RuntimeDir, Log: cfg.Log, Admit: hub.Ask, StoreOptions: cfg.Store, RequestHold: hold, Guard: cfg.Guard,
		RefuseRequest: func(o object.Object) string { return refuseRemote(cfg.RuntimeDir, o) }})
	if err != nil {
		return nil, err
	}
	if m != nil && m.candidate {
		cfg.upgradeFault("after-migration")
	}
	if cfg.LibDir == "" {
		cfg.LibDir = filepath.Join(cfg.StateDir, "lib")
	}
	ctx, stop := context.WithCancel(ctx)
	d := &Daemon{cfg: cfg, log: cfg.Log, node: n, adm: hub, managed: m, ctx: ctx, stop: stop,
		run: newRunning(), flushFailed: map[string]string{}, programs: map[string]program{}, pub: map[string]published{}}
	if d.delGen, err = n.Store().LastGen(); err != nil {
		stop()
		_ = n.Close()
		return nil, err
	}
	d.registerStatusOwners()
	d.svc = svc.New(svc.Config{Node: n, RuntimeDir: cfg.RuntimeDir, Log: cfg.Log, ResolveListen: d.resolveListen, ChildCurrent: d.childCurrent, Secrets: secretSource{d}})
	d.spawn(func() { d.svc.Run(ctx) })
	supConfig := supapi.Config{Mesh: cfg.Mesh, Launch: cfg.Launch, Instance: d.registerInstance, OnStatus: d.instanceStatus, Independent: d.independentSupervisor, Wrap: d.tracked, Log: d.log}
	if m != nil {
		supConfig.Token = m.seed.Token
		supConfig.Action = func(ctx context.Context, action string, ev supervisor.Event) error {
			return m.action(d, ctx, action, ev)
		}
		if err := m.beforeServe(d); err != nil {
			d.Close()
			return nil, err
		}
	}
	d.sup = supapi.New(supConfig)
	n.Engine().SetGuardExplainer(d.explainGuard)
	// Work out what should run before a supervisor can ask: an empty set
	// would make it stop everything.
	if err := d.flushStaged(); err != nil {
		d.log.Error("commit staged objects", "err", err)
	}
	if err := d.reconcile(); err != nil {
		if m != nil && m.candidate {
			d.Close()
			return nil, err
		}
		d.log.Error("reconcile", "err", err)
	}
	fail := func(err error) (*Daemon, error) {
		stop()
		d.Close()
		return nil, err
	}
	if m != nil && m.candidate {
		cfg.upgradeFault("bind")
	}
	// control.sock goes first. A supervisor's health check and its ready
	// signal both go through supervisor.sock, so once that answers every
	// other socket the daemon serves has to exist already.
	if err := d.listen(ctx, "control.sock", d.serveControl); err != nil {
		return fail(err)
	}
	if err := d.listen(ctx, "supervisor.sock", d.sup.Serve); err != nil {
		return fail(err)
	}
	if cfg.SupervisorConn != nil {
		d.spawn(func() { _ = d.sup.ServeConn(ctx, own.Wrap(cfg.SupervisorConn)) })
	}
	d.heartbeat.Store(time.Now().UnixNano())
	if m != nil {
		d.spawn(func() { m.report(d) })
	}
	n.Peer().SetManageHandler(d.serveManage)
	d.spawn(func() { n.Run(ctx) })
	d.spawn(func() { d.loop(ctx) })
	d.spawn(func() { d.guardLoop(ctx) })
	if n.Departing() {
		d.spawn(func() { d.resumeLeave(ctx) })
	}
	d.log.Info("warren started", "node", n.Name(), "mesh", n.Mesh(), "key", n.Self())
	return d, nil
}

// Close ends the daemon: it cancels its context and closes the role
// sockets, waits for every goroutine and request the daemon started to
// return, and only then closes the node and its store. It is safe to call
// more than once and concurrently (every call returns after the first has
// finished), and must not be called from a goroutine the daemon started.
func (d *Daemon) Close() {
	d.closeOnce.Do(d.close)
}

func (d *Daemon) close() {
	d.stop()
	d.recMu.Lock()
	d.closeRoles()
	d.recMu.Unlock()
	d.svc.Close()
	d.lifeMu.Lock()
	d.closing = true
	d.lifeMu.Unlock()
	d.wg.Wait()
	_ = d.node.Close()
}

// spawn runs f in a goroutine Close waits for. It reports false, without
// running f, once Close has begun waiting.
func (d *Daemon) spawn(f func()) bool {
	if !d.enter() {
		return false
	}
	joined.Go(&d.wg, f)
	return true
}

// enter counts one more piece of work Close waits for; the caller calls
// d.wg.Done when it ends. False once Close has begun waiting.
func (d *Daemon) enter() bool {
	d.lifeMu.Lock()
	defer d.lifeMu.Unlock()
	if d.closing {
		return false
	}
	d.wg.Add(1)
	return true
}

// tracked counts each request of h as work Close waits for. Its context
// ends when the server closes the connection, which Close does first. The
// inflight count drops before the request's wg.Done, which joined.Handler
// calls once the counting handler has returned. Nothing here may stand in
// for joined.Handler: the leak check relies on the frame that holds the Done
// being joined's (see the joined package doc).
func (d *Daemon) tracked(h http.Handler) http.Handler {
	return joined.Handler(&d.wg, d.enter, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		d.inflight.Add(1)
		defer d.inflight.Add(-1)
		h.ServeHTTP(w, r)
	}), refuseClosing)
}

// refuseClosing answers a request that arrives once its owner is closing.
var refuseClosing = upgrade.ErrorHandler(http.StatusServiceUnavailable, "not-available", "shutting down")

// stopSoon ends the daemon after wait, unless it is ending already. The
// goroutine is counted, so Close joins it, and it does not hold Close up.
func (d *Daemon) stopSoon(wait time.Duration) {
	d.spawn(func() {
		t := time.NewTimer(wait)
		defer t.Stop()
		select {
		case <-t.C:
			d.stop()
		case <-d.ctx.Done():
		}
	})
}

// Done is closed when the daemon has ended (its context, or a leave).
func (d *Daemon) Done() <-chan struct{} { return d.ctx.Done() }

// Node is the mesh node.
func (d *Daemon) Node() *mesh.Node { return d.node }

// Services is the service layer.
func (d *Daemon) Services() *svc.Registry { return d.svc }

func (d *Daemon) listen(ctx context.Context, name string, serve func(context.Context, net.Listener) error) error {
	p := filepath.Join(d.cfg.RuntimeDir, name)
	ln, err := fsutil.ListenUnixMode(p, 0o600)
	if err != nil {
		return err
	}
	if !d.spawn(func() {
		if err := serve(ctx, ln); err != nil && ctx.Err() == nil {
			d.log.Error("socket", "name", name, "err", err)
		}
	}) {
		_ = ln.Close()
		return errors.New("daemon closed")
	}
	return nil
}

// loop reconciles when the committed objects change and publishes the
// node's Status facts.
func (d *Daemon) loop(ctx context.Context) {
	t := time.NewTicker(d.loopTick())
	defer t.Stop()
	for {
		d.advanceFullPass(time.Now())
		changed := d.node.Engine().State().Changed
		if d.node.Mesh() != "" {
			// Staged objects a flush could not commit (a refusal, a full
			// store) are retried while any remain.
			// Stale rows count too: only a flush drops them.
			if has, err := d.hasStagedRows(); err == nil && has {
				if err := d.flushStaged(); err != nil && ctx.Err() == nil {
					d.log.Warn("commit staged objects", "err", err)
				}
			}
		}
		if err := d.reconcile(); err != nil && ctx.Err() == nil {
			d.log.Error("reconcile", "err", err)
		}
		d.reconcileOwnSecrets()
		d.publish()
		d.checkLinkConfigs()
		d.reconcileDistributions()
		if _, err := d.collectGarbage(false); err != nil && ctx.Err() == nil {
			// Hourly: a stuck collection must not go unseen.
			d.log.Warn("garbage collection failed", "err", err)
		}
		d.heartbeat.Store(time.Now().UnixNano())
		select {
		case <-ctx.Done():
			return
		case <-changed:
			// Sync delivers objects in pages: let a burst settle.
			select {
			case <-time.After(50 * time.Millisecond):
			case <-ctx.Done():
				return
			}
		case <-t.C:
		}
	}
}

// Leave makes this node leave its mesh. After a peer acknowledged the Leave
// it stops every program, wipes the key and the store, and ends the daemon:
// its supervisor starts it again with a fresh key and no mesh.
func (d *Daemon) Leave(ctx context.Context) error {
	if err := d.node.Leave(ctx); err != nil {
		return err
	}
	return d.wipe()
}

// resumeLeave continues a departure found at start: the same signed Leave is
// sent until a peer acknowledges it, then the wipe is finished. A node whose
// key left without it knowing (a restored backup) waits for `warren mesh leave`.
func (d *Daemon) resumeLeave(ctx context.Context) {
	if ok, _ := d.node.Engine().LeaveAcknowledged(); !ok {
		if view := d.node.Engine().State().Members; view.Left(d.node.Self()) {
			if _, err := d.node.Engine().PrepareLeave(); err != nil {
				d.log.Warn("this node's key has left the mesh; run `warren mesh leave` to wipe its state")
				return
			}
		}
	}
	for ctx.Err() == nil {
		err := d.Leave(ctx)
		if err == nil {
			return
		}
		if !errors.Is(err, mesh.ErrNotConfirmed) {
			d.log.Error("resume leave", "err", err)
		}
		select {
		case <-time.After(5 * time.Second):
		case <-ctx.Done():
		}
	}
}

func (d *Daemon) wipe() error {
	d.mu.Lock()
	if d.wiped {
		d.mu.Unlock()
		return nil
	}
	d.wiped = true
	d.mu.Unlock()
	// Stop everything before the state goes: an empty desired set, then
	// wait for the supervisor to report that nothing runs.
	d.recMu.Lock()
	d.closeRoles()
	d.sup.SetDesired(nil)
	d.recMu.Unlock()
	deadline := time.Now().Add(20 * time.Second)
	for d.sup.Supervisor() != "" && time.Now().Before(deadline) {
		busy := false
		for _, st := range d.sup.Status() {
			busy = busy || st.State == supervisor.StateRunning || st.State == supervisor.StateStarting || st.State == supervisor.StateStopping
		}
		if !busy {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	err := d.node.Wipe()
	_ = os.RemoveAll(filepath.Join(d.cfg.RuntimeDir, "programs"))
	// Nothing of the old mesh needs its binaries any more: keep only the
	// seed's, which the restarted Warren and its supervisor still run.
	d.resetRefs()
	d.log.Info("left the mesh; state wiped")
	d.stopSoon(200 * time.Millisecond) // let the control answer go out
	return err
}
