package daemon

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/supapi"
	"github.com/warren-mesh/warren-mesh/internal/termsafe"
	"github.com/warren-mesh/warren-mesh/sdk/supervisor"
	"github.com/warren-mesh/warren-mesh/sdk/version"
)

// Status facts this node publishes about itself:
// `program.<name>` for every Program, at most once per 10 s with changes
// coalesced, and `node.summary` whenever it changes. Status is signed like
// every object but not journaled. What is retired is the owners' to say
// (status_owners.go), not a memory of what was published here.

// programStatusInterval is the least time between two published versions of
// one program's Status.
var programStatusInterval = 10 * time.Second

// maxSummaryList bounds each list in node.summary; the body says how many
// entries it left out (and publishing shrinks it if it is still too large).
const maxSummaryList = 200

// maxSummaryPolicyBytes bounds the policy rules node.summary carries, by their
// encoded size: a NodePolicy may be up to the payload limit, and the summary
// must still be signable when it grows or goes stale.
const maxSummaryPolicyBytes = 64 << 10

type published struct {
	body string
	at   time.Time
}

// ProgramStatus is a program as `warren status` and `Status/<self>/program.<name>`
// show it. The Status body carries the same fields.
type ProgramStatus struct {
	Name       string              `json:"name,omitempty"`
	State      string              `json:"state"`
	Since      string              `json:"since,omitempty"`
	Detail     string              `json:"detail,omitempty"`
	Supervisor string              `json:"supervisor,omitempty"`
	Instance   string              `json:"instance,omitempty"`
	PID        int                 `json:"pid,omitempty"`
	Restarts   int                 `json:"restarts,omitempty"`
	LastExit   *supervisor.Exit    `json:"lastExit,omitempty"`
	Enabled    bool                `json:"enabled"`
	External   bool                `json:"external,omitempty"`
	Roles      []string            `json:"roles,omitempty"`
	Instances  []supervisor.Status `json:"instances"`
	// InstancesOmitted counts the instances Warren dropped from the
	// supervisor's report for being over supapi.MaxInstances.
	InstancesOmitted int `json:"instancesOmitted,omitempty"`

	// ran is how long Warren has itself seen this run of the program going,
	// on its own clock, firstSeen when it first saw it, and observed says it
	// has seen it at all (see supapi.Observed). Health is judged from these;
	// Since is only shown.
	ran       time.Duration
	firstSeen time.Time // of the process, whatever spec it was reported with
	firstRun  time.Time // of this run (the process under this spec)
	observed  bool
}

// maxPublishedInstances bounds the instances a program's Status lists. It
// bounds only what is published: Warren tracks every instance a supervisor
// reports (live ones for secret rotation, ended ones to clean up).
const maxPublishedInstances = 32

// publishedInstances is the instances a program's Status lists, at most
// maxPublishedInstances, in name order, and how many it left out. The ones
// that are live (starting, running, stopping) come first, then the current
// one, then the newest, so what is dropped never depends on Current or Since
// being set.
func publishedInstances(all []supervisor.Status) ([]supervisor.Status, int) {
	live := func(st supervisor.Status) bool {
		return st.State == supervisor.StateStarting || st.State == supervisor.StateRunning || st.State == supervisor.StateStopping
	}
	omitted := 0
	if len(all) > maxPublishedInstances {
		slices.SortStableFunc(all, func(a, b supervisor.Status) int {
			switch {
			case live(a) != live(b):
				if live(a) {
					return -1
				}
				return 1
			case a.Current != b.Current:
				if a.Current {
					return -1
				}
				return 1
			}
			if c := b.Since.Compare(a.Since); c != 0 {
				return c
			}
			return strings.Compare(a.Instance, b.Instance)
		})
		omitted = len(all) - maxPublishedInstances
		all = all[:maxPublishedInstances]
	}
	slices.SortFunc(all, func(a, b supervisor.Status) int { return strings.Compare(a.Instance, b.Instance) })
	return all, omitted
}

// formatSince is how a program's start shows in its status. It keeps the
// fraction of a second: health checks measure how long a program has run
// from it, and a whole-second value would count up to a second that never
// passed (a program that crashes at once would look to have run 1s).
func formatSince(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

// ranHealthy says whether the program has run for the window: it is
// running and Warren has seen that run going for the window, between a report
// that first had it running and the start of the pass of a later one that had
// the same run running again. That never counts time nobody saw and needs no
// clock but Warren's own. It is one observation of the window: a program seen
// running for the window and gone a moment later was healthy by this
// definition, so a window should be longer than the time a failing program
// needs to fail. After Warren restarts it has seen nothing, so health waits
// for a fresh window.
//
// A program that must be new (notBefore, the candidate's commit; zero for
// none) counts only if Warren first saw this process (the instance, PID and
// start the supervisor reports, whatever spec it runs under) at or after the
// second of the commit: a process it saw before was the old version. The
// supervisor's reported start is not used for that, since a supervisor may
// report it in whole seconds or not at all, and the second of slack absorbs a
// small step of the wall clock between the commit and the first report. The
// supervisor is trusted to report each launch as a new process; the digest the
// status must match keeps an instance of the old spec from counting, and the
// process rule is a guard against honest mistakes, not against a supervisor
// that misreports what it runs.
func (p ProgramStatus) ranHealthy(window time.Duration, notBefore time.Time) bool {
	if p.State != supervisor.StateRunning || !p.observed || p.ran < window {
		return false
	}
	return notBefore.IsZero() || !p.firstSeen.Before(notBefore.Truncate(time.Second))
}

// maxReasonText bounds the text of one program in a reason, so that one
// long error cannot crowd the others out of a Status detail.
const maxReasonText = 200

// detail adds to a reason the program's own account of itself, flattened to
// one line and cut, when there is one.
func detail(d string) string {
	d = termsafe.Line(d)
	if d == "" {
		return ""
	}
	if len(d) > maxReasonText {
		d = object.CutUTF8(d, maxReasonText-3) + "..."
	}
	return " (" + d + ")"
}

// restarts adds how often the program restarted, when it did.
func restarts(n int) string {
	switch n {
	case 0:
		return ""
	case 1:
		return ", restarted 1 time"
	}
	return fmt.Sprintf(", restarted %d times", n)
}

// unhealthyPrograms says in a few words which enabled Programs among
// objects have not run for the window and why, for the detail of an attempt
// that failed by timeout. A program whose current run is new (it restarted)
// is said to have restarted, not blamed on the supervisor. Only a run first
// seen at least the window ago and still short of it is the sign of a
// supervisor that does not report again while programs run. changed and committedAt are
// those of ownedProgramsRan.
func unhealthyPrograms(progs map[string]ProgramStatus, objects map[string]string, window time.Duration, now time.Time, changed map[string]bool, committedAt time.Time) string {
	var out []string
	for _, key := range slices.Sorted(maps.Keys(objects)) {
		id, err := object.ParseKey(key)
		if err != nil || id.Kind != object.KindProgram {
			continue
		}
		var notBefore time.Time
		if changed[key] {
			notBefore = committedAt
		}
		p, ok := progs[id.Name]
		switch {
		case !ok:
			out = append(out, id.Name+": unknown to the supervisor")
		case !p.Enabled || p.ranHealthy(window, notBefore):
		case p.State != supervisor.StateRunning:
			out = append(out, id.Name+": "+p.State+detail(p.Detail)+restarts(p.Restarts))
		case !p.observed:
			out = append(out, id.Name+": not seen running in a status without an error"+detail(p.Detail))
		case p.ran >= window:
			out = append(out, id.Name+": still the run from before the candidate's commit"+detail(p.Detail))
		case now.Sub(p.firstRun) >= window && p.Detail != "":
			out = append(out, fmt.Sprintf("%s: seen running for %s of %s over %s%s; its reports carry an error, which does not extend the run", id.Name, p.ran.Round(time.Millisecond), window, now.Sub(p.firstRun).Round(time.Second), detail(p.Detail)))
		case now.Sub(p.firstRun) >= window:
			out = append(out, fmt.Sprintf("%s: seen running for %s of %s over %s; a supervisor must report again every few seconds", id.Name, p.ran.Round(time.Millisecond), window, now.Sub(p.firstRun).Round(time.Second)))
		default:
			out = append(out, fmt.Sprintf("%s: the current run, a new one%s, seen for %s of %s%s", id.Name, restarts(p.Restarts), p.ran.Round(time.Millisecond), window, detail(p.Detail)))
		}
	}
	return strings.Join(out, "; ")
}

// ownedProgramsRan says whether every enabled Program among objects (an
// applied version's object keys) has run for the window (see
// ranHealthy). A Program whose key is in changed, a key the candidate's
// commit changed, must also have started at or after committedAt: a start
// before it is the old version still running.
func ownedProgramsRan(progs map[string]ProgramStatus, objects map[string]string, window time.Duration, changed map[string]bool, committedAt time.Time) bool {
	for key := range objects {
		id, err := object.ParseKey(key)
		if err != nil || id.Kind != object.KindProgram {
			continue
		}
		p, ok := progs[id.Name]
		if !ok {
			return false
		}
		if !p.Enabled {
			continue
		}
		var notBefore time.Time
		if changed[key] {
			notBefore = committedAt
		}
		if !p.ranHealthy(window, notBefore) {
			return false
		}
	}
	return true
}

// Programs is every reconciled program with its status, by name.
func (d *Daemon) Programs() []ProgramStatus {
	instances, observed := d.sup.Report()
	st := supapi.Representatives(instances)
	sup := d.sup.Supervisor()
	d.mu.Lock()
	defer d.mu.Unlock()
	out := []ProgramStatus{}
	for _, p := range d.programs {
		ps := ProgramStatus{Name: p.Name, Enabled: p.Enabled, External: p.External, Roles: p.Roles, Instances: []supervisor.Status{}}
		for _, instance := range instances {
			if instance.ID == p.Name && instance.Instance != "" {
				instance.Launch = ""
				ps.Instances = append(ps.Instances, instance)
			}
		}
		ps.Instances, ps.InstancesOmitted = publishedInstances(ps.Instances)
		s, reported := st[p.Name]
		switch {
		case p.Name == "warren" && d.managed != nil:
			ps.State, ps.Supervisor, ps.Instance, ps.PID = supervisor.StateRunning, sup, "i1", os.Getpid()
		case p.External:
			ps.State = "external"
		case p.Problem == "waiting-artifact":
			ps.State = "waiting-artifact"
		case p.Problem != "":
			ps.State, ps.Detail = "failed", p.Problem
		case sup == "":
			ps.State, ps.Detail = "pending", "no supervisor is connected"
		case !reported || s.Spec != p.Digest:
			ps.State = "pending"
		default:
			ps.State, ps.Supervisor, ps.Instance = s.State, sup, s.Instance
			ps.PID, ps.Restarts, ps.LastExit = s.PID, s.Restarts, s.LastExit
			if s.Error != "" {
				ps.Detail = s.Error
			} else if s.State != supervisor.StateRunning && s.LastExit != nil {
				ps.Detail = s.LastExit.Reason
			}
			if !s.Since.IsZero() {
				ps.Since = formatSince(s.Since)
			}
			if seen, ok := observed.Seen(s); ok {
				ps.ran, ps.firstSeen, ps.firstRun, ps.observed = seen.Ran, seen.First, seen.FirstRun, true
			}
		}
		// The detail is the supervisor's text or a problem's: it is
		// published in a Status, whose detail is bounded.
		ps.Detail = object.CapStatusDetail(ps.Detail)
		out = append(out, ps)
	}
	slices.SortFunc(out, func(a, b ProgramStatus) int {
		if a.Name < b.Name {
			return -1
		}
		return 1
	})
	return out
}

func statusObject(self, name string, body any) object.Object {
	raw, _ := json.Marshal(body)
	return object.Object{APIVersion: object.GroupWarren, Kind: object.KindStatus,
		Metadata: object.Metadata{Scope: self, Name: name}, Body: raw}
}

// publish signs the Status facts that changed. It is called from the
// daemon's loop only.
func (d *Daemon) publish() {
	e := d.node.Engine()
	st := e.State()
	if st.Mesh == "" || st.Departing || st.ClockAhead || !st.Members.Active(d.node.Self()) {
		return
	}
	now := time.Now()
	self := d.node.Self()
	live := map[string]bool{}
	for _, ps := range d.Programs() {
		name := "program." + ps.Name
		live[name] = true
		ps.Name, ps.Roles = "", nil
		ps.PID = 0 // a pid means nothing off this machine
		for i := range ps.Instances {
			ps.Instances[i].PID = 0
			// The full refusal text stays local (control API, logs).
			if ps.Instances[i].Problem != "" {
				ps.Instances[i].Problem = "register-refused"
			}
		}
		raw, _ := json.Marshal(ps)
		d.mu.Lock()
		last := d.pub[name]
		d.mu.Unlock()
		if last.body == string(raw) || now.Sub(last.at) < programStatusInterval {
			continue
		}
		if _, err := e.Publish(statusObject(self, name, ps), false); err != nil {
			d.log.Debug("publish status", "name", name, "err", err)
			continue
		}
		d.mu.Lock()
		d.pub[name] = published{string(raw), now}
		d.mu.Unlock()
	}
	// A program that is gone: its Status goes too, as does every other
	// Status of this node that no owner wants.
	d.sweepStatus()
	summary := d.Summary()
	raw, _ := json.Marshal(summary)
	d.mu.Lock()
	same := d.summary == string(raw)
	d.mu.Unlock()
	if same {
		return
	}
	if _, err := e.Publish(statusObject(self, "node.summary", summary), false); err != nil {
		d.log.Debug("publish node.summary", "err", err)
		return
	}
	d.mu.Lock()
	d.summary = string(raw)
	d.mu.Unlock()
}

// Summary is the body of Status `node.summary`: what peers need to know of
// this node to select it and to see how it is managed.
type Summary struct {
	State      string        `json:"state"`
	Platform   string        `json:"platform"`
	Version    string        `json:"version"`
	Links      []SummaryLink `json:"links"`
	LinksMore  int           `json:"linksOmitted,omitempty"`
	Generation uint64        `json:"generation"`
	Policy     SummaryPolicy `json:"policy"`
	SelfUpdate any           `json:"selfUpdate"`
}

// SummaryLink is one Link in the summary.
type SummaryLink struct {
	Name    string `json:"name"`
	Program string `json:"program"`
	Up      bool   `json:"up"`
	Address string `json:"address,omitempty"`
}

// SummaryPolicy is the committed NodePolicy's accept rules and the
// committed objects whose deploying key they no longer accept.
type SummaryPolicy struct {
	Accept      []json.RawMessage    `json:"accept"`
	AcceptMore  int                  `json:"acceptOmitted,omitempty"`
	StaleBy     []receive.Deployment `json:"staleBy"`
	StaleByMore int                  `json:"staleByOmitted,omitempty"`
}

// Summary builds the node summary from the committed state.
func (d *Daemon) Summary() Summary {
	s := Summary{State: "running", Platform: runtime.GOOS + "/" + runtime.GOARCH, Version: version.Version,
		Links: []SummaryLink{}, Policy: SummaryPolicy{Accept: []json.RawMessage{}, StaleBy: []receive.Deployment{}}}
	s.Generation, _ = d.node.Store().LastGen()
	d.recMu.Lock()
	programs := map[string]string{}
	for id, prog := range d.run.links {
		programs[id] = prog
	}
	d.recMu.Unlock()
	servers := d.node.Links()
	for id, prog := range programs {
		l := SummaryLink{Name: id, Program: prog}
		if srv := servers[id]; srv != nil {
			self, up := srv.Up()
			l.Up, l.Address = up, self.Address
		}
		s.Links = append(s.Links, l)
	}
	slices.SortFunc(s.Links, func(a, b SummaryLink) int {
		if a.Name < b.Name {
			return -1
		}
		return 1
	})
	if n := len(s.Links) - maxSummaryList; n > 0 {
		s.Links, s.LinksMore = s.Links[:maxSummaryList], n
	}
	if v, err := d.committed(object.KindNodePolicy, object.FixedName); err == nil {
		var spec struct {
			Accept []json.RawMessage `json:"accept"`
		}
		if json.Unmarshal(v.Object.Spec, &spec) == nil && spec.Accept != nil {
			s.Policy.Accept = spec.Accept
		}
	}
	if n := len(s.Policy.Accept) - maxSummaryList; n > 0 {
		s.Policy.Accept, s.Policy.AcceptMore = s.Policy.Accept[:maxSummaryList], n
	}
	size := 0
	for i, rule := range s.Policy.Accept {
		if size += len(rule); size > maxSummaryPolicyBytes {
			s.Policy.AcceptMore += len(s.Policy.Accept) - i
			s.Policy.Accept = s.Policy.Accept[:i]
			break
		}
	}
	if stale, err := d.node.Engine().StaleBy(); err == nil && stale != nil {
		s.Policy.StaleBy = stale
	}
	if n := len(s.Policy.StaleBy) - maxSummaryList; n > 0 {
		s.Policy.StaleBy, s.Policy.StaleByMore = s.Policy.StaleBy[:maxSummaryList], n
	}
	return s
}
