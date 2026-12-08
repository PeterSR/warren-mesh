package daemon

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/artifact"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/svc"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/selector"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

// The reconciler makes the node's object set true. It is the only code that
// creates or removes program directories and role sockets, and the only one
// that gives the supervisor its desired set. It runs after every local
// commit and whenever the engine reports a change, and it is idempotent: it
// compares the objects with what it made last time.

// program is one reconciled Program or ExternalProgram.
type program struct {
	Name       string
	External   bool
	Enabled    bool
	Spec       supervisor.ProgramSpec
	Serial     bool
	LinkConfig json.RawMessage
	LinkShared json.RawMessage
	Digest     string   // of the desired entry, "" when the supervisor gets none
	Problem    string   // why the program cannot be handed to the supervisor
	Roles      []string // "service:bench", "link:tcp", ...
}

type roleSpec struct {
	Program string `json:"program"`
}

type serviceSpec struct {
	Program     string             `json:"program"`
	Protocols   []string           `json:"protocols"`
	Allow       selector.PeerRules `json:"allow"`
	Reach       selector.PeerRules `json:"reach"`
	Inbound     string             `json:"inbound"`
	Listen      string             `json:"listen"`
	ServiceName string             `json:"serviceName"`
	Sockets     struct {
		To bool `json:"to"`
	} `json:"sockets"`
}

type admissionSocket struct {
	spec string
	ln   net.Listener
	stop func()
}

// running is what the reconciler has made.
type running struct {
	stores     map[string]storeSocket
	children   map[string]string
	dirs       map[string]bool            // program directories
	links      map[string]string          // Link name -> program
	admissions map[string]admissionSocket // program -> admission.sock
	services   map[string]string          // Service name -> fingerprint of its spec
}

func newRunning() running {
	return running{stores: map[string]storeSocket{}, children: map[string]string{}, dirs: map[string]bool{}, links: map[string]string{}, admissions: map[string]admissionSocket{}, services: map[string]string{}}
}

// serviceToSpec maps a Service object to the service layer's spec.
func serviceToSpec(o object.Object) (svc.Spec, error) {
	var s serviceSpec
	if err := json.Unmarshal(o.Spec, &s); err != nil {
		return svc.Spec{}, err
	}
	ann := map[string]string{}
	for k, v := range o.Metadata.Annotations {
		if !strings.HasPrefix(k, object.AnnPrefix) {
			ann[k] = v
		}
	}
	spec := svc.Spec{ID: o.Metadata.Name, Program: s.Program, Labels: o.Metadata.Labels, Annotations: ann,
		Protocols: s.Protocols, Allow: s.Allow, Reach: s.Reach, Listen: s.Listen, ToSockets: s.Sockets.To, ServiceName: s.ServiceName}
	if s.Inbound == "raw" {
		spec.Inbound = svc.InboundRaw
	}
	return spec, spec.Validate()
}

// resolveListen is the service layer's delivery-time check of a raw
// Service's listen path, with the locality the reconciler recorded.
func (d *Daemon) resolveListen(service, listen string) (string, error) {
	d.localMu.Lock()
	prog, local := d.listenProgram[service], d.listenLocal[service]
	d.localMu.Unlock()
	if prog == "" {
		return "", errors.New("no such raw service")
	}
	return resolveListen(d.cfg.RuntimeDir, prog, listen, local)
}

// refuseRemote is the judgement of a request from another member that the
// engine asks about: a Service whose raw listen path this node would refuse
// for a remote request. It answers the reason, or "".
func refuseRemote(runtimeDir string, o object.Object) string {
	if o.Kind != object.KindService {
		return ""
	}
	var s serviceSpec
	if json.Unmarshal(o.Spec, &s) != nil {
		return ""
	}
	if err := checkListen(runtimeDir, s.Program, s.Listen, false); err != nil {
		return "listen: " + err.Error()
	}
	return ""
}

func (d *Daemon) programDir(name string) string { return svc.ProgramDir(d.cfg.RuntimeDir, name) }

// pruneProgramDirs removes the directories under programs/ that belong to
// no Program or ExternalProgram (as of the last reconciled set): those of
// programs deleted while Warren ran, and those a previous run left behind.
// A program directory holds its instance directories, which go only when
// the supervisor reports the instance ended, so it stays while any
// instance of it is known: a deleted program's processes may take their
// stop timeout to end. Until the first status report after a start has
// swept the instance directories of the previous run, a directory that
// held one at start stays too. It runs on every reconcile pass, so a directory
// goes on the pass after its last instance ended. recMu held.
func (d *Daemon) pruneProgramDirs() {
	d.mu.Lock()
	programs, read := d.programs, d.programsRead
	d.mu.Unlock()
	root := filepath.Join(d.cfg.RuntimeDir, "programs")
	ents, err := os.ReadDir(root)
	if !read || err != nil {
		return
	}
	d.instanceMu.Lock()
	swept := d.instancesSwept
	d.instanceMu.Unlock()
	for _, e := range ents {
		name := e.Name()
		if _, ok := programs[name]; ok || (name == "warren" && d.managed != nil) || d.knownInstances(name) {
			continue
		}
		if !swept && d.leftInstances[name] {
			continue
		}
		_ = os.RemoveAll(filepath.Join(root, name))
		delete(d.run.dirs, name)
	}
}

// scanLeftInstances records, once, which program directories hold an
// instance directory before this run made any. recMu held.
func (d *Daemon) scanLeftInstances() {
	if d.leftInstances != nil {
		return
	}
	d.leftInstances = map[string]bool{}
	root := filepath.Join(d.cfg.RuntimeDir, "programs")
	programs, _ := os.ReadDir(root)
	for _, p := range programs {
		ents, _ := os.ReadDir(filepath.Join(root, p.Name()))
		for _, e := range ents {
			if e.IsDir() && supervisor.ValidInstance(e.Name()) {
				d.leftInstances[p.Name()] = true
			}
		}
	}
}

// reconcile brings the node in line with its current object set.
func (d *Daemon) reconcile() error {
	d.recMu.Lock()
	defer d.recMu.Unlock()
	if d.ctx.Err() != nil || d.frozen {
		return nil
	}
	d.scanLeftInstances()
	// The generation this pass reflects: a guard is ready only once the
	// reconciler applied its generation.
	gen, err := d.node.Store().LastGen()
	if err != nil {
		return err
	}
	// Deleted Programs lose their state directory, on every pass and also
	// when nothing else changed.
	d.retireDeleted(gen)
	objs, local, fp, err := d.current()
	if err != nil {
		return err
	}
	name := d.node.Name()
	d.adm.SetNode(name, d.node.Self())
	// Secret deliveries depend on more than the committed objects (the
	// creators' versions, membership, policy): they are part of what was
	// reconciled.
	sfp, err := d.evaluateSecrets(objs)
	if err != nil {
		return err
	}
	fp += "\n" + sfp + "\n" + d.artifactFingerprint(objs) + "\npass " + d.passKey()
	// Failed secrets/ writes are retried on their backoff whether or not
	// anything else changed.
	d.retrySecretFiles()
	if fp == d.seen {
		d.recGen.Store(gen)
		d.pruneProgramDirs()
		return nil
	}
	problems := map[string]bool{}
	programs := map[string]*program{}
	for _, o := range objs {
		switch o.Kind {
		case object.KindProgram:
			p := &program{Name: o.Metadata.Name, Enabled: true}
			if err := json.Unmarshal(o.Spec, &p.Spec); err != nil {
				p.Problem = "bad spec: " + err.Error()
			}
			if p.Spec.Enabled != nil {
				p.Enabled = *p.Spec.Enabled
			}
			programs[p.Name] = p
		case object.KindExternalProgram:
			programs[o.Metadata.Name] = &program{Name: o.Metadata.Name, External: true, Enabled: true}
		}
	}
	// Program directories first: every role socket lives in one.
	for name, p := range programs {
		if err := checkProgramPaths(d.cfg.RuntimeDir, name); err != nil {
			p.Problem = err.Error()
			continue
		}
		if err := os.MkdirAll(filepath.Join(d.programDir(name), svc.Instance), 0o700); err != nil {
			p.Problem = err.Error()
			continue
		}
		d.run.dirs[name] = true
		if holdsState(p) {
			if err := d.ensureStateDir(name); err != nil {
				p.Problem = err.Error()
			}
		}
	}
	var errs []error
	note := func(o object.Object, err error) {
		problems[o.Kind+"/"+o.Metadata.Name] = true
		errs = append(errs, fmt.Errorf("%s/%s: %w", o.Kind, o.Metadata.Name, err))
	}
	role := func(o object.Object) *program {
		var r roleSpec
		if err := json.Unmarshal(o.Spec, &r); err != nil {
			note(o, err)
			return nil
		}
		p := programs[r.Program]
		if p == nil {
			note(o, fmt.Errorf("its program %q is not there", r.Program))
			return nil
		}
		if p.Problem != "" {
			note(o, errors.New(p.Problem))
			return nil
		}
		return p
	}

	for _, o := range objs {
		if o.Kind != object.KindSupervisor {
			continue
		}
		p := role(o)
		if p == nil {
			continue
		}
		if !p.External {
			note(o, errors.New("a Supervisor must point to an ExternalProgram"))
			continue
		}
		p.Roles = append(p.Roles, "supervisor:"+o.Metadata.Name)
	}

	// Links.
	links := map[string]string{}
	linkConfigs := map[string]json.RawMessage{}
	linkShared := map[string]json.RawMessage{}
	taken := map[string]string{}
	for _, o := range objs {
		if o.Kind != object.KindLink {
			continue
		}
		p := role(o)
		if p == nil {
			continue
		}
		if other, dup := taken[p.Name]; dup {
			note(o, fmt.Errorf("program %s already fills the Link %s", p.Name, other))
			continue
		}
		taken[p.Name] = o.Metadata.Name
		links[o.Metadata.Name] = p.Name
		var spec struct{ Config, Shared json.RawMessage }
		_ = json.Unmarshal(o.Spec, &spec)
		linkConfigs[o.Metadata.Name], linkShared[o.Metadata.Name] = spec.Config, spec.Shared
		p.LinkConfig, p.LinkShared = spec.Config, spec.Shared
		p.Roles = append(p.Roles, "link:"+o.Metadata.Name)
		p.Serial = true
	}
	// Learned routes follow the Link objects, not whether a Link's program
	// runs: one that is broken for a reconcile keeps them.
	exists := map[string]bool{}
	for _, o := range objs {
		if o.Kind == object.KindLink {
			exists[o.Metadata.Name] = true
		}
	}
	d.node.KeepLinks(exists)
	servers := d.node.Links()
	for id, prog := range d.run.links {
		if links[id] != prog || !servers[id].ConfigMatches(linkConfigs[id], linkShared[id]) {
			d.node.RemoveLink(id)
			_ = os.Remove(filepath.Join(d.programDir(prog), "link.sock"))
			delete(d.run.links, id)
		}
	}
	for id, prog := range links {
		if _, ok := d.run.links[id]; ok {
			continue
		}
		if _, err := d.node.AddLink(d.ctx, id, prog, d.programDir(prog), linkConfigs[id], linkShared[id]); err != nil {
			problems["Link/"+id] = true
			errs = append(errs, fmt.Errorf("in Link/%s: %w", id, err))
			continue
		}
		d.run.links[id] = prog
	}

	// Admission plugins, one socket per program.
	admissions := map[string]string{}
	for _, o := range objs {
		if o.Kind != object.KindAdmission {
			continue
		}
		p := role(o)
		if p == nil {
			continue
		}
		if admissions[p.Name] != "" {
			note(o, fmt.Errorf("program %s already fills an Admission", p.Name))
			continue
		}
		admissions[p.Name] = string(o.Spec)
		p.Roles = append(p.Roles, "admission:"+o.Metadata.Name)
	}
	for prog, a := range d.run.admissions {
		if admissions[prog] != a.spec {
			a.stop()
			_ = a.ln.Close()
			_ = os.Remove(filepath.Join(d.programDir(prog), "admission.sock"))
			delete(d.run.admissions, prog)
		}
	}
	for prog, raw := range admissions {
		if _, ok := d.run.admissions[prog]; ok {
			continue
		}
		sock := filepath.Join(d.programDir(prog), "admission.sock")
		ln, err := fsutil.ListenUnix(sock)
		if err != nil {
			errs = append(errs, fmt.Errorf("admission socket of %s: %w", prog, err))
			continue
		}
		var spec struct {
			Timeout string
			Config  json.RawMessage
		}
		_ = json.Unmarshal([]byte(raw), &spec)
		timeout, _ := time.ParseDuration(spec.Timeout)
		timeout = min(timeout, object.MaxAdmissionTimeout)
		ctx, stop := context.WithCancel(d.ctx)
		d.run.admissions[prog] = admissionSocket{spec: raw, ln: ln, stop: stop}
		if !d.spawn(func() { _ = d.adm.ServeConfigured(ctx, prog, ln, timeout, spec.Config) }) {
			_ = ln.Close()
		}
	}

	// Services: at most one per program.
	services := map[string]svc.Spec{}
	listenLocal, listenProgram := map[string]bool{}, map[string]string{}
	owner := map[string]string{}
	for _, o := range objs {
		if o.Kind != object.KindService {
			continue
		}
		p := role(o)
		if p == nil {
			continue
		}
		if other, dup := owner[p.Name]; dup {
			note(o, fmt.Errorf("program %s already has the Service %s", p.Name, other))
			continue
		}
		spec, err := serviceToSpec(o)
		if err == nil {
			err = checkListen(d.cfg.RuntimeDir, p.Name, spec.Listen, local[o.Identity().Key()])
		}
		if err != nil {
			note(o, err)
			continue
		}
		owner[p.Name] = spec.ID
		spec.Managed = !p.External
		services[spec.ID] = spec
		listenLocal[spec.ID], listenProgram[spec.ID] = local[o.Identity().Key()], p.Name
		p.Roles = append(p.Roles, "service:"+spec.ID)
		p.Serial = p.Serial || spec.Listen != "" || spec.Inbound == svc.InboundRaw
	}
	d.localMu.Lock()
	d.listenLocal, d.listenProgram = listenLocal, listenProgram
	d.localMu.Unlock()
	for id := range d.run.services {
		if _, ok := services[id]; !ok {
			d.svc.Remove(id)
			delete(d.run.services, id)
		}
	}
	// A service moved to another program is removed first, so a program is
	// never asked to hold two.
	for id, spec := range services {
		b, _ := json.Marshal(spec)
		if old, ok := d.run.services[id]; ok && old != string(b) && !sameProgram(old, spec.Program) {
			d.svc.Remove(id)
			delete(d.run.services, id)
		}
	}
	for id, spec := range services {
		b, _ := json.Marshal(spec)
		if d.run.services[id] == string(b) {
			continue
		}
		if err := d.svc.Add(spec); err != nil {
			errs = append(errs, fmt.Errorf("in Service/%s: %w", id, err))
			continue
		}
		d.run.services[id] = string(b)
	}

	stores := map[string]receive.StoreRole{}
	for _, o := range objs {
		if o.Kind != object.KindStoreAccess || o.Metadata.UID == "" {
			continue
		}
		p := role(o)
		if p == nil {
			continue
		}
		if _, ok := stores[p.Name]; ok {
			note(o, fmt.Errorf("program %s already fills a StoreAccess", p.Name))
			continue
		}
		stores[p.Name] = receive.StoreRole{Name: o.Metadata.Name, UID: o.Metadata.UID, Program: p.Name}
		p.Roles = append(p.Roles, "store:"+o.Metadata.Name)
	}
	if err := d.reconcileStores(stores); err != nil {
		errs = append(errs, err)
	}

	if err := d.reconcileChildren(objs); err != nil {
		errs = append(errs, err)
	}

	// The supervisor's desired set.
	var desired []supervisor.Program
	view := map[string]program{}
	for _, p := range programs {
		slices.Sort(p.Roles)
		if !p.External && p.Name != "warren" && p.Problem == "" {
			if c, problem := d.desired(p); problem != "" {
				p.Problem = problem
			} else {
				p.Digest = c.Digest
				desired = append(desired, c)
			}
		}
		view[p.Name] = *p
	}
	slices.SortFunc(desired, func(a, b supervisor.Program) int { return strings.Compare(a.Name, b.Name) })

	d.mu.Lock()
	d.programs, d.programsRead = view, true
	d.mu.Unlock()
	if err := d.syncSecretFiles(); err != nil {
		errs = append(errs, err)
	}
	d.sup.SetDesired(desired)
	// Directories of programs that are gone, after their roles were closed
	// and the supervisor was told to stop them.
	d.pruneProgramDirs()
	d.applyNode(objs)
	err = errors.Join(errs...)
	if err == nil {
		d.seen = fp
	}
	d.mu.Lock()
	d.problems = problems
	d.mu.Unlock()
	d.recGen.Store(gen)
	d.statusChanged()
	return err
}

func sameProgram(oldSpec, program string) bool {
	var old svc.Spec
	return json.Unmarshal([]byte(oldSpec), &old) == nil && old.Program == program
}

// artifactFingerprint says which Program artifacts are stored: one
// arriving commits nothing, yet a Program waiting for it can run now. The
// count of damaged artifacts dropped tells apart the pass that dropped one
// (it saw it stored) from the one after it was stored again.
func (d *Daemon) artifactFingerprint(objs []object.Object) string {
	var b strings.Builder
	s := d.artifacts()
	for _, o := range objs {
		if o.Kind != object.KindProgram {
			continue
		}
		var spec struct {
			Artifact string `json:"artifact"`
		}
		if json.Unmarshal(o.Spec, &spec) != nil || spec.Artifact == "" {
			continue
		}
		if h, err := artifact.ParseRef(spec.Artifact); err == nil {
			fmt.Fprintf(&b, "%s=%t\n", h, s.Has(h))
		}
	}
	d.dists.mu.Lock()
	fmt.Fprintf(&b, "discards=%d", d.dists.discards)
	d.dists.mu.Unlock()
	return b.String()
}

// desired carries the complete Program.spec and a resolved local image.
func (d *Daemon) desired(p *program) (supervisor.Program, string) {
	path := p.Spec.Path
	switch {
	case p.Spec.Artifact != "":
		var problem string
		if path, problem = d.artifactPath(p.Spec.Artifact); problem != "" {
			return supervisor.Program{}, problem
		}
	case !filepath.IsAbs(p.Spec.Path):
		return supervisor.Program{}, "path must be absolute (relative paths come with bundles)"
	}
	info, err := os.Stat(path)
	if err != nil {
		return supervisor.Program{}, err.Error()
	}
	if !info.Mode().IsRegular() {
		return supervisor.Program{}, "program path must be a regular file"
	}
	if err := fsutil.CheckNotScript(path); err != nil {
		return supervisor.Program{}, err.Error()
	}
	sum, err := fsutil.SHA256File(path)
	if err != nil {
		return supervisor.Program{}, err.Error()
	}
	if p.Spec.Artifact != "" && "sha256:"+sum != p.Spec.Artifact {
		return supervisor.Program{}, d.discardDamaged(strings.TrimPrefix(p.Spec.Artifact, "sha256:"))
	}
	c := supervisor.Program{Name: p.Name, Spec: p.Spec, Binary: supervisor.Binary{Path: path, SHA256: sum}, Serial: p.Serial}
	// The digest covers which secret epochs the program runs with (so a new
	// epoch of an env or `onChange: restart` entry restarts it), never the
	// values: digests are published in Status.
	marker, env, err := d.secretLaunch(p.Name)
	if err != nil {
		return supervisor.Program{}, err.Error()
	}
	raw, _ := json.Marshal(c)
	raw = append(raw, marker...)
	raw = append(raw, p.LinkConfig...)
	if len(p.LinkShared) > 0 {
		raw = append(raw, "\x00shared\x00"...)
		raw = append(raw, p.LinkShared...)
	}
	c.Digest = fmt.Sprintf("sha256:%x", sha256.Sum256(raw))
	c.SecretEnv = env
	return c, ""
}

// applyNode carries out the committed Node object: the log level.
func (d *Daemon) applyNode(objs []object.Object) {
	if d.cfg.Level == nil {
		return
	}
	for _, o := range objs {
		if o.Kind != object.KindNode {
			continue
		}
		var spec struct {
			LogLevel string `json:"logLevel"`
		}
		if json.Unmarshal(o.Spec, &spec) == nil && spec.LogLevel != "" {
			_ = d.cfg.Level.UnmarshalText([]byte(spec.LogLevel))
		}
	}
}

// closeRoles closes every role socket (recMu held): the daemon is ending.
func (d *Daemon) closeRoles() {
	for _, sock := range d.run.stores {
		sock.close()
	}
	for id, prog := range d.run.links {
		d.node.RemoveLink(id)
		_ = os.Remove(filepath.Join(d.programDir(prog), "link.sock"))
	}
	for prog, a := range d.run.admissions {
		a.stop()
		_ = a.ln.Close()
		_ = os.Remove(filepath.Join(d.programDir(prog), "admission.sock"))
	}
	for id := range d.run.services {
		d.svc.Remove(id)
	}
	d.run = newRunning()
	d.frozen = true
}

// statusChanged tells the service layer which programs run: a raw service
// is up while its program does.
func (d *Daemon) statusChanged() {
	st := d.sup.Status()
	d.mu.Lock()
	type upd struct {
		service string
		running bool
	}
	var upds []upd
	for _, p := range d.programs {
		for _, r := range p.Roles {
			if id, ok := strings.CutPrefix(r, "service:"); ok {
				upds = append(upds, upd{id, p.External || st[p.Name].State == supervisor.StateRunning})
			}
		}
	}
	d.mu.Unlock()
	for _, u := range upds {
		d.svc.SetRunning(u.service, u.running)
	}
}
