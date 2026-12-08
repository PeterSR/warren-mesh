package daemon

import (
	"context"
	"errors"
	"io"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/internal/supapi"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/joined"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

// The host side of the lockout guard and Rollout health:
// the engine owns the durable decisions; this side tells it when a guarded
// generation is ready and what the health checks found, and closes the
// principal's channels when a guard becomes ready.

const guardPoll = 250 * time.Millisecond

func (d *Daemon) guardLoop(ctx context.Context) {
	t := time.NewTicker(guardPoll)
	defer t.Stop()
	poll := d.cfg.RolloutPoll
	if poll <= 0 {
		poll = 2 * time.Second
	}
	var lastRollout time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if d.node.Mesh() == "" {
			continue
		}
		d.checkGuards()
		if time.Since(lastRollout) >= poll {
			lastRollout = time.Now()
			d.checkRollouts()
		}
	}
}

// checkGuards enforces deadlines and marks committed guards ready once the
// reconciler applied their generation and every replaced plugin is ready.
func (d *Daemon) checkGuards() {
	e := d.node.Engine()
	if err := e.CheckGuards(); err != nil {
		d.log.Warn("lockout guard", "err", err)
	}
	guards, err := e.OpenGuards()
	if err != nil || len(guards) == 0 {
		return
	}
	for _, g := range guards {
		if g.State != store.GuardCommitted || d.recGen.Load() < g.Gen {
			continue
		}
		if !d.guardPluginsReady(g) {
			continue
		}
		principal, at, err := e.GuardReady(g.Attempt)
		if err != nil {
			continue
		}
		d.log.Info("lockout guard ready; waiting for the principal's confirm", "principal", d.node.NameOf(principal), "generation", g.Gen)
		// The principal confirms over a pipe opened after ready.
		d.node.Peer().CloseSessions(principal, at)
	}
}

// guardPluginsReady reports whether every plugin the guarded generation
// replaced is ready: no role or object of it failed to reconcile, every
// Link it touches is up, and every managed Program filling a role it
// touches runs.
//
// A Program the generation stopped (or deleted) fills no Link any more, so
// its Link is not waited for; whether it had gone down yet would be a race.
// Instead the guard is ready only once the supervisor reports the
// Program's process gone, because until then the Link still carries
// sessions and the principal could confirm over the very route the change
// removes. Ready says the process is gone. That the principal can still
// reach the node some other way is proven only by its confirm over a fresh
// channel: if the stopped Program was the last route, none arrives and the
// guard rolls the change back.
func (d *Daemon) guardPluginsReady(g *store.Guard) bool {
	gen, err := d.node.Store().Generation(g.Gen)
	if err != nil {
		return false
	}
	d.mu.Lock()
	problems := d.problems
	progs := d.programs
	d.mu.Unlock()
	changed := map[string]bool{}
	for _, c := range gen.Changes {
		id, err := object.ParseKey(c.Key)
		if err != nil {
			return false
		}
		if problems[id.Kind+"/"+id.Name] {
			return false
		}
		changed[id.Kind+"/"+id.Name] = true
	}
	st := d.sup.Status()
	links := d.node.Links()
	// A Program deleted by the generation is stopped the same way.
	for key := range changed {
		if name, ok := strings.CutPrefix(key, object.KindProgram+"/"); ok {
			if _, there := progs[name]; !there && supapi.IsLive(st[name]) {
				return false
			}
		}
	}
	// fillers counts the enabled programs filling each Link.
	fillers := map[string]int{}
	for _, p := range progs {
		for _, r := range p.Roles {
			if id, ok := strings.CutPrefix(r, "link:"); ok && p.Enabled {
				fillers[id]++
			}
		}
	}
	for name, p := range progs {
		touched := changed[object.KindProgram+"/"+name] || changed[object.KindExternalProgram+"/"+name]
		// An ExternalProgram is always built enabled (reconcile.go).
		stopped := !p.Enabled
		for _, r := range p.Roles {
			kind, id, _ := strings.Cut(r, ":")
			roleKind := map[string]string{"link": object.KindLink, "admission": object.KindAdmission,
				"store": object.KindStoreAccess, "supervisor": object.KindSupervisor}[kind]
			if roleKind == "" || !(touched || changed[roleKind+"/"+id]) {
				continue
			}
			if stopped && supapi.IsLive(st[name]) {
				return false
			}
			if roleKind == object.KindLink && !stopped {
				srv := links[id]
				if srv == nil {
					return false
				}
				if _, up := srv.Up(); !up {
					return false
				}
			}
			if !p.External && p.Enabled && st[name].State != supervisor.StateRunning {
				return false
			}
		}
	}
	// A changed Link must be up if an enabled program fills it or none does.
	// One whose fillers are all stopped is not waited for: the stopped ones
	// are checked above.
	for key := range changed {
		if id, ok := strings.CutPrefix(key, object.KindLink+"/"); ok {
			if v, err := d.committed(object.KindLink, id); err == nil && !v.Deleted {
				if fillers[id] == 0 && linkFilled(progs, id) {
					continue
				}
				if srv := links[id]; srv == nil {
					return false
				} else if _, up := srv.Up(); !up {
					return false
				}
			}
		}
	}
	return true
}

// linkFilled says whether any program, enabled or not, fills the Link.
func linkFilled(progs map[string]program, id string) bool {
	for _, p := range progs {
		if slices.Contains(p.Roles, "link:"+id) {
			return true
		}
	}
	return false
}

// commitOf is the keys a generation changed and the time it committed. A
// Program among the keys must be a run Warren first saw after that time to
// count for the attempt (see ranHealthy).
func commitOf(gen *store.Generation) (map[string]bool, time.Time) {
	changed := map[string]bool{}
	for _, ch := range gen.Changes {
		changed[ch.Key] = true
	}
	return changed, time.Unix(0, gen.At)
}

// serviceUp says whether a Program that provides the service runs.
func serviceUp(progs []ProgramStatus, name string) bool {
	return slices.ContainsFunc(progs, func(p ProgramStatus) bool {
		return slices.Contains(p.Roles, "service:"+name) && (p.External || p.State == supervisor.StateRunning)
	})
}

// explainAttempt is what an attempt that failed by healthy.timeout was
// waiting for, in a few words. It runs under the engine's lock: it reads
// the daemon's programs and the store, and asks the engine nothing.
func (d *Daemon) explainAttempt(c receive.RolloutCheck) string {
	if d.recGen.Load() < c.Generation {
		return "this node had not applied the candidate yet"
	}
	var changed map[string]bool
	var committedAt time.Time
	if gen, err := d.node.Store().Generation(c.Generation); err == nil {
		changed, committedAt = commitOf(gen)
	}
	list := d.Programs()
	progs := map[string]ProgramStatus{}
	for _, p := range list {
		progs[p.Name] = p
	}
	var why []string
	if w := unhealthyPrograms(progs, c.Objects, c.Running, time.Now(), changed, committedAt); w != "" {
		why = append(why, w)
	}
	for _, svc := range c.Present {
		if !serviceUp(list, svc) {
			why = append(why, "service "+svc+" is not running")
		}
	}
	if c.Core {
		why = append(why, "the Warren upgrade was not promoted")
	}
	return strings.Join(why, "; ")
}

// checkRollouts evaluates the health of attempts applied here and fails
// those past healthy.timeout.
func (d *Daemon) checkRollouts() {
	e := d.node.Engine()
	// A failure by timeout says why, for an attempt that fails.
	if err := e.CheckRollouts(d.explainAttempt); err != nil {
		d.log.Warn("rollout", "err", err)
	}
	checks, err := e.RolloutChecks()
	if err != nil || len(checks) == 0 {
		return
	}
	progs := map[string]ProgramStatus{}
	for _, p := range d.Programs() {
		progs[p.Name] = p
	}
	for _, c := range checks {
		if c.Core {
			// healthy only after a core upgrade is promoted.
			if intent, err := e.CoreIntent(); err != nil || intent.Subject == c.Digest {
				continue
			}
		}
		if d.recGen.Load() < c.Generation {
			continue
		}
		var changed map[string]bool
		var committedAt time.Time
		if gen, err := d.node.Store().Generation(c.Generation); err == nil {
			changed, committedAt = commitOf(gen)
		}
		healthy := ownedProgramsRan(progs, c.Objects, c.Running, changed, committedAt)
		for _, svcName := range c.Present {
			if !healthy {
				break
			}
			healthy = serviceUp(d.Programs(), svcName)
		}
		if healthy {
			if err := e.DecideRollout(c.Rollout, c.Digest, store.RolloutHealthy, ""); err != nil {
				d.log.Warn("rollout decision", "err", err)
			}
		}
	}
}

// maxFollowStreams caps the concurrent remote log follows per caller.
const maxFollowStreams = 4

func (d *Daemon) followSlot(key string) bool {
	d.followMu.Lock()
	defer d.followMu.Unlock()
	if d.follows[key] >= maxFollowStreams {
		return false
	}
	if d.follows == nil {
		d.follows = map[string]int{}
	}
	d.follows[key]++
	return true
}

func (d *Daemon) followDone(key string) {
	d.followMu.Lock()
	defer d.followMu.Unlock()
	if d.follows[key]--; d.follows[key] <= 0 {
		delete(d.follows, key)
	}
}

// serveManage answers the remote reads: logs and status,
// each authorized per call by the committed NodePolicy (`logs`, `status`
// or `*`). A follow stream ends as soon as the grant goes.
func (d *Daemon) serveManage(key string, w http.ResponseWriter, r *http.Request) {
	what := strings.TrimPrefix(r.URL.Path, "/v1/peer/manage/")
	grant := map[string]string{"logs": object.GrantLogs, "status": object.GrantStatus}[what]
	e := d.node.Engine()
	ok, err := e.Accepted(key, grant)
	if err != nil {
		upgrade.WriteError(w, http.StatusServiceUnavailable, "not-available", "policy unavailable")
		return
	}
	if !ok {
		upgrade.WriteError(w, http.StatusForbidden, "not-granted", "the committed NodePolicy does not grant "+grant)
		return
	}
	if what == "status" {
		upgrade.WriteJSON(w, http.StatusOK, d.Status())
		return
	}
	if q := r.URL.Query().Get("follow"); q == "true" || q == "1" {
		if !d.followSlot(key) {
			upgrade.WriteError(w, http.StatusTooManyRequests, "too-many-follows", "too many follow streams from this caller")
			return
		}
		defer d.followDone(key)
	}
	ctx, cancel := context.WithCancel(r.Context())
	// The watcher reads the store: the request ends only after it has.
	var watcher sync.WaitGroup
	defer func() {
		cancel()
		watcher.Wait()
	}()
	watcher.Add(1)
	joined.Go(&watcher, func() {
		for {
			changed := e.State().Changed
			if ok, err := e.Accepted(key, grant); err != nil || !ok {
				cancel()
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-changed:
			case <-time.After(time.Second):
			}
		}
	})
	r = r.WithContext(ctx)
	if d.managed == nil {
		supervisor.ServeLogs(w, r, d.cfg.StateDir)
		return
	}
	c := supervisor.NewClient(filepath.Join(d.managed.seed.RuntimeDir, "lifecycle.sock"))
	c.Token = d.managed.seed.Token
	defer c.Close()
	res, err := c.Open(ctx, http.MethodGet, "logs?"+r.URL.RawQuery, nil)
	if err != nil {
		var se *supervisor.StatusError
		if errors.As(err, &se) {
			upgrade.WriteError(w, http.StatusBadGateway, "logs", se.Body)
			return
		}
		upgrade.WriteError(w, http.StatusServiceUnavailable, "logs-unavailable", err.Error())
		return
	}
	defer res.Body.Close()
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	rc := http.NewResponseController(w)
	buf := make([]byte, 32<<10)
	for {
		n, err := res.Body.Read(buf)
		if n > 0 {
			_ = rc.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if _, werr := w.Write(buf[:n]); werr != nil {
				return
			}
			_ = rc.Flush()
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				return
			}
			return
		}
	}
}

// guardStatus is the lockout guard part of `warren status`.
func (d *Daemon) guardStatus() []receive.GuardInfo {
	var out []receive.GuardInfo
	rows, err := d.node.Store().Guards()
	if err != nil {
		return nil
	}
	for _, g := range rows {
		if !g.Open() {
			continue
		}
		info := receive.GuardInfo{ID: g.Gen, Attempt: g.Attempt, Kind: store.GuardKindChange, Subject: g.Subject,
			SubjectKind: g.SubjectKind, State: g.State}
		if g.ReadyAt != 0 {
			info.ReadyAt = time.Unix(0, g.ReadyAt).UTC().Format(time.RFC3339Nano)
			info.ConfirmDeadline = time.Unix(0, g.ConfirmDeadline).UTC().Format(time.RFC3339Nano)
		}
		out = append(out, info)
	}
	return out
}
