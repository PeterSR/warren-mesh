package daemon

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/internal/supapi"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

var t0 = time.Date(2026, 12, 5, 23, 12, 5, 0, time.UTC)

func at(ms int) time.Time { return t0.Add(time.Duration(ms) * time.Millisecond) }

// supervisorRig is a real supervisor API on a fake clock with one supervisor
// session, and a daemon showing what it reports.
type supervisorRig struct {
	t   *testing.T
	d   *Daemon
	c   *supervisor.Client
	ctx context.Context
	mu  sync.Mutex
	now time.Time
}

func newSupervisorRig(t *testing.T) *supervisorRig {
	t.Helper()
	r := &supervisorRig{t: t, now: t0}
	ln, err := net.Listen("unix", filepath.Join(t.TempDir(), "s.sock"))
	if err != nil {
		t.Fatal(err)
	}
	token := supervisor.Nonce()
	s := supapi.New(supapi.Config{Mesh: "mesh", Token: token, Launch: supervisor.Nonce(), Now: func() time.Time {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.now
	}})
	s.SetDesired(nil)
	var cancel context.CancelFunc
	r.ctx, cancel = context.WithCancel(t.Context())
	t.Cleanup(cancel)
	go s.Serve(r.ctx, ln)
	r.c = supervisor.NewClient(ln.Addr().String())
	t.Cleanup(func() { r.c.Close() })
	if _, err := r.c.Handshake(r.ctx, supervisor.Handshake{Name: "exec", Backend: "exec", Contract: supervisor.Contract, Token: token}); err != nil {
		t.Fatal(err)
	}
	r.d = &Daemon{sup: s, programs: map[string]program{"web": {Name: "web", Enabled: true, Digest: specD1}}}
	return r
}

// pass is a supervisor pass that begins at begin (it asks for what is
// desired) and whose report arrives at end.
func (r *supervisorRig) pass(begin, end int, st supervisor.Status) {
	r.t.Helper()
	r.set(begin)
	if err := r.c.Do(r.ctx, http.MethodGet, "desired", nil, &supervisor.Desired{}); err != nil {
		r.t.Fatal(err)
	}
	r.set(end)
	if err := r.c.Do(r.ctx, http.MethodPut, "status", supervisor.StatusReport{Instances: []supervisor.Status{st}}, nil); err != nil {
		r.t.Fatal(err)
	}
}

func (r *supervisorRig) set(ms int) {
	r.mu.Lock()
	r.now = at(ms)
	r.mu.Unlock()
}

func (r *supervisorRig) web() ProgramStatus {
	r.t.Helper()
	for _, p := range r.d.Programs() {
		if p.Name == "web" {
			return p
		}
	}
	r.t.Fatal("no web program")
	return ProgramStatus{}
}

func webRun(since time.Time, errText string) supervisor.Status {
	return webProc(7, specD1, since, errText)
}

func webProc(pid int, spec string, since time.Time, errText string) supervisor.Status {
	return supervisor.Status{ID: "web", State: supervisor.StateRunning, PID: pid, Since: since, Spec: spec, Error: errText}
}

// The status keeps the exact start the supervisor reported. A start cut to
// whole seconds made a crashing program look older than it was.
func TestProgramStatusKeepsTheExactStart(t *testing.T) {
	r := newSupervisorRig(t)
	since := at(900)
	r.pass(0, 10, webRun(since, ""))
	p := r.web()
	if got, err := time.Parse(time.RFC3339Nano, p.Since); err != nil || !got.Equal(since) {
		t.Fatalf("since %q (%v), want %v", p.Since, err, since)
	}
}

// Health follows what Warren saw, not the start the supervisor reports: a
// program whose start is long ago has been seen for nothing at first, then
// for as long as passes found it running.
func TestProgramHealthFollowsWhatWarrenSaw(t *testing.T) {
	r := newSupervisorRig(t)
	old := at(-60_000)
	r.pass(0, 100, webRun(old, ""))
	if p := r.web(); !p.observed || p.ran != 0 || !p.firstRun.Equal(at(100)) || !p.firstSeen.Equal(at(100)) {
		t.Fatalf("first sighting: %+v", p)
	}
	r.pass(2000, 2100, webRun(old, ""))
	if p := r.web(); p.ran != 1900*time.Millisecond {
		t.Fatalf("second sighting: ran %v, want 1.9s (first report to the start of the second pass)", p.ran)
	}
	// A report that re-sends the status with an error is not a sighting.
	r.pass(9000, 9100, webRun(old, "inspect failed"))
	if p := r.web(); p.ran != 1900*time.Millisecond {
		t.Fatalf("an error report grew the run: %v", p.ran)
	}
}

// The SDK re-sends an instance's last running status with an error when its
// backend cannot inspect it (a unit systemd has not finished with, a systemctl
// that times out). Such a status is not a sighting, however old its start.
func TestResentStatusWithErrorIsNotHealthy(t *testing.T) {
	r := newSupervisorRig(t)
	r.pass(0, 100, webRun(at(-10_000), "unit x.service: main pid 7 exited and systemd has not recorded its status yet"))
	r.pass(20_000, 20_100, webRun(at(-10_000), "unit x.service: main pid 7 exited and systemd has not recorded its status yet"))
	key := object.Identity{Kind: object.KindProgram, Scope: "node", Name: "web"}.Key()
	progs := map[string]ProgramStatus{"web": r.web()}
	if ownedProgramsRan(progs, map[string]string{key: "x"}, 5*time.Second, nil, time.Time{}) {
		t.Fatalf("a status the backend could not confirm counted as healthy: %+v", progs["web"])
	}
}

func TestProgramsRanForTheWindow(t *testing.T) {
	// seen is a run Warren first saw at firstMs (ms after t0) and has seen
	// going for ran; the reported start does not matter to health.
	seen := func(state string, firstMs int, ran time.Duration, observed bool) ProgramStatus {
		return ProgramStatus{Name: "web", Enabled: true, State: state, ran: ran, firstSeen: at(firstMs), observed: observed}
	}
	const window = time.Second
	key := object.Identity{Kind: object.KindProgram, Scope: "node", Name: "web"}.Key()
	objects := map[string]string{key: "x"}
	cases := []struct {
		name      string
		p         ProgramStatus
		changed   bool
		committed time.Time
		want      bool
	}{
		{"short run", seen("running", 0, 900*time.Millisecond, true), false, time.Time{}, false},
		{"full window", seen("running", 0, time.Second, true), false, time.Time{}, true},
		{"not running", seen("starting", 0, 5*time.Second, true), false, time.Time{}, false},
		{"never seen", seen("running", 0, 5*time.Second, false), false, time.Time{}, false},
		// The commit at 10:00:00.400 of the second the supervisor reports
		// in whole seconds; Warren first saw the new run at .700.
		{"new run in the second of the commit", seen("running", 700, 5*time.Second, true), true, at(400), true},
		{"seen a second before the commit", seen("running", -600, 5*time.Second, true), true, at(400), false},
		// A wall clock stepped back by 300ms between the commit and the
		// first sighting: still inside the second of the commit.
		{"clock stepped back", seen("running", 100, 5*time.Second, true), true, at(400), true},
		{"clock stepped back past the second", seen("running", -100, 5*time.Second, true), true, at(400), false},
		{"unchanged program may predate the commit", seen("running", -5000, 5*time.Second, true), false, at(400), true},
	}
	for _, c := range cases {
		changed := map[string]bool{}
		if c.changed {
			changed[key] = true
		}
		if got := ownedProgramsRan(map[string]ProgramStatus{"web": c.p}, objects, window, changed, c.committed); got != c.want {
			t.Errorf("%s: healthy %v, want %v", c.name, got, c.want)
		}
	}
	if ownedProgramsRan(map[string]ProgramStatus{}, objects, window, nil, time.Time{}) {
		t.Error("a program the supervisor does not know counted as healthy")
	}
	off := ProgramStatus{Name: "web", Enabled: false}
	if !ownedProgramsRan(map[string]ProgramStatus{"web": off}, objects, window, nil, time.Time{}) {
		t.Error("a disabled program blocked health")
	}
}

// A supervisor that reports no start at all, or one in whole seconds, still
// has its programs seen: the start is shown, never needed.
func TestHealthNeedsNoReportedStart(t *testing.T) {
	r := newSupervisorRig(t)
	r.pass(0, 100, webRun(time.Time{}, ""))
	r.pass(2000, 2100, webRun(time.Time{}, ""))
	p := r.web()
	if !p.observed || p.ran != 1900*time.Millisecond || p.Since != "" {
		t.Fatalf("%+v", p)
	}
	key := object.Identity{Kind: object.KindProgram, Scope: "node", Name: "web"}.Key()
	if !ownedProgramsRan(map[string]ProgramStatus{"web": p}, map[string]string{key: "x"}, time.Second, nil, time.Time{}) {
		t.Fatal("a program without a reported start was never healthy")
	}
}

// The reasons an attempt that failed by timeout gives: a restarting program
// is said to restart, and only a run seen for the window's time and still
// short of it is blamed on the supervisor's cadence.
func TestUnhealthyProgramsSaysWhy(t *testing.T) {
	key := func(n string) string { return object.Identity{Kind: object.KindProgram, Scope: "node", Name: n}.Key() }
	now := at(100_000)
	progs := map[string]ProgramStatus{
		"once":    {Name: "once", Enabled: true, State: "running", observed: true, ran: 0, firstRun: at(0)},
		"fresh":   {Name: "fresh", Enabled: true, State: "running", observed: true, ran: time.Second, firstRun: at(99_000)},
		"looping": {Name: "looping", Enabled: true, State: "running", observed: true, ran: 1500 * time.Millisecond, firstRun: at(98_500), Restarts: 9},
		"stale":   {Name: "stale", Enabled: true, State: "running", observed: true, ran: 2 * time.Second, firstRun: at(0), Restarts: 1},
		"good":    {Name: "good", Enabled: true, State: "running", observed: true, ran: time.Minute, firstRun: at(0), firstSeen: at(50_000)},
		"old":     {Name: "old", Enabled: true, State: "running", observed: true, ran: time.Minute, firstRun: at(0), firstSeen: at(0), Detail: "inspect: old"},
		"down":    {Name: "down", Enabled: true, State: "failed", Restarts: 3, Detail: "exit 1"},
		"waiting": {Name: "waiting", Enabled: true, State: "pending", Detail: "no supervisor is connected"},
		"errors":  {Name: "errors", Enabled: true, State: "running"},
		// Re-sent with an error: its run is kept but never extends.
		"erroring": {Name: "erroring", Enabled: true, State: "running", observed: true, ran: 0, firstRun: at(0), Detail: "inspect: permission denied"},
		"errnew":   {Name: "errnew", Enabled: true, State: "running", observed: true, ran: time.Second, firstRun: at(99_000), Detail: "inspect: slow"},
		"off":      {Name: "off"},
	}
	objects := map[string]string{}
	for n := range progs {
		objects[key(n)] = ""
	}
	objects[key("gone")] = ""
	changed := map[string]bool{key("old"): true, key("good"): true}
	got := unhealthyPrograms(progs, objects, 30*time.Second, now, changed, at(40_000))
	want := "down: failed (exit 1), restarted 3 times; " +
		"errnew: the current run, a new one, seen for 1s of 30s (inspect: slow); " +
		"erroring: seen running for 0s of 30s over 1m40s (inspect: permission denied); its reports carry an error, which does not extend the run; " +
		"errors: not seen running in a status without an error; " +
		"fresh: the current run, a new one, seen for 1s of 30s; gone: unknown to the supervisor; " +
		"looping: the current run, a new one, restarted 9 times, seen for 1.5s of 30s; " +
		"old: still the run from before the candidate's commit (inspect: old); " +
		"once: seen running for 0s of 30s over 1m40s; a supervisor must report again every few seconds; " +
		"stale: seen running for 2s of 30s over 1m40s; a supervisor must report again every few seconds; " +
		"waiting: pending (no supervisor is connected)"
	if got != want {
		t.Fatalf("got  %q\nwant %q", got, want)
	}
	if got := unhealthyPrograms(map[string]ProgramStatus{"x": {Name: "x", Enabled: true, State: "running", Detail: "boom"}},
		map[string]string{key("x"): ""}, time.Second, now, nil, time.Time{}); got != "x: not seen running in a status without an error (boom)" {
		t.Fatalf("%q", got)
	}
	if one := restarts(1); one != ", restarted 1 time" {
		t.Fatalf("%q", one)
	}
}

// A node that has not applied the candidate yet says so.
func TestExplainAttemptNotApplied(t *testing.T) {
	d := &Daemon{}
	d.recGen.Store(4)
	if got := d.explainAttempt(receive.RolloutCheck{Generation: 5}); got != "this node had not applied the candidate yet" {
		t.Fatalf("%q", got)
	}
}

// A supervisor that reports neither a PID nor a start and replaces a process
// under the same instance is known by its spec: the replacement is new.
func TestProcessWithoutPidOrStartIsKnownBySpec(t *testing.T) {
	r := newSupervisorRig(t)
	r.pass(-5100, -5000, webProc(0, specD0, time.Time{}, ""))
	r.pass(600, 700, webProc(0, specD1, time.Time{}, ""))
	r.pass(60_000, 60_100, webProc(0, specD1, time.Time{}, ""))
	key := object.Identity{Kind: object.KindProgram, Scope: "node", Name: "web"}.Key()
	if !ownedProgramsRan(map[string]ProgramStatus{"web": r.web()}, map[string]string{key: "x"}, time.Second, map[string]bool{key: true}, at(400)) {
		t.Fatalf("the replacement of a process that names no PID or start was taken for the old one: %+v", r.web())
	}
}

// A process Warren saw before the commit does not become a new one by being
// reported under the new spec: its first sighting is the process's.
func TestRelabelledOldProcessIsNotTheCandidate(t *testing.T) {
	r := newSupervisorRig(t)
	since := at(-3_600_000)
	r.pass(-5100, -5000, webProc(7, specD0, since, "")) // the old version, seen before the commit
	r.pass(600, 700, webProc(7, specD1, since, ""))     // the same process, now labelled d1
	r.pass(6000, 6100, webProc(7, specD1, since, ""))
	p := r.web()
	if !p.observed || p.ran < 5*time.Second {
		t.Fatalf("setup: %+v", p)
	}
	key := object.Identity{Kind: object.KindProgram, Scope: "node", Name: "web"}.Key()
	if ownedProgramsRan(map[string]ProgramStatus{"web": p}, map[string]string{key: "x"}, time.Second, map[string]bool{key: true}, at(400)) {
		t.Fatalf("a process seen before the commit counted as the candidate: first seen %v", p.firstSeen)
	}
}

// Through real passes: a run still going from before the commit is not the
// candidate, a new process first seen after it is. (The first sighting moving
// with every later report would make the old run look new.)
func TestChangedProgramNeedsAProcessFirstSeenAfterTheCommit(t *testing.T) {
	r := newSupervisorRig(t)
	key := object.Identity{Kind: object.KindProgram, Scope: "node", Name: "web"}.Key()
	objects, changed := map[string]string{key: "x"}, map[string]bool{key: true}
	healthy := func() bool {
		return ownedProgramsRan(map[string]ProgramStatus{"web": r.web()}, objects, time.Second, changed, at(400))
	}
	since := at(-60_000)
	r.pass(-5100, -5000, webRun(since, ""))
	r.pass(2000, 2100, webRun(since, ""))
	if healthy() {
		t.Fatal("the run from before the commit counted")
	}
	r.pass(2200, 2300, webProc(9, specD1, at(2200), ""))
	r.pass(6000, 6100, webProc(9, specD1, at(2200), ""))
	if !healthy() {
		t.Fatalf("a new process first seen after the commit did not count: %+v", r.web())
	}
}

// The commit time a candidate's Programs are compared with is exact.
func TestCommitOfKeepsTheExactTimeAndKeys(t *testing.T) {
	gen := &store.Generation{At: at(900).UnixNano() + 123, Changes: []store.Change{{Key: "Program/node/web"}}}
	changed, committedAt := commitOf(gen)
	if !changed["Program/node/web"] || len(changed) != 1 {
		t.Fatalf("changed %v", changed)
	}
	if want := time.Unix(0, gen.At); !committedAt.Equal(want) || committedAt.Nanosecond()%1000 != 123 {
		t.Fatalf("committed at %v, want %v", committedAt, want)
	}
}

// A supervisor that names a PID but no start, or a start but no PID, still
// has a process it already reported under another spec known as the old one.
func TestRelabelledProcessWithPartialIdentity(t *testing.T) {
	key := object.Identity{Kind: object.KindProgram, Scope: "node", Name: "web"}.Key()
	for name, id := range map[string]struct {
		pid   int
		since time.Time
	}{"pid without a start": {7, time.Time{}}, "start without a pid": {0, at(-3_600_000)}} {
		r := newSupervisorRig(t)
		r.pass(-5100, -5000, webProc(id.pid, specD0, id.since, ""))
		r.pass(600, 700, webProc(id.pid, specD1, id.since, ""))
		r.pass(6000, 6100, webProc(id.pid, specD1, id.since, ""))
		if ownedProgramsRan(map[string]ProgramStatus{"web": r.web()}, map[string]string{key: "x"}, time.Second, map[string]bool{key: true}, at(400)) {
			t.Errorf("%s: a process seen before the commit counted as the candidate", name)
		}
	}
}

// A program's own text in a reason is one line and bounded, so one program
// cannot crowd out the others or pass for the next reason.
func TestReasonTextIsFlattenedAndBounded(t *testing.T) {
	if got := detail("a\nb; c\x1b[31m"); got != " (a b; c[31m)" {
		t.Fatalf("%q", got)
	}
	long := detail(strings.Repeat("\u00e9", 500))
	if len(long) > maxReasonText+3 || !utf8.ValidString(long) || !strings.HasSuffix(long, "...)") {
		t.Fatalf("%d bytes: %q", len(long), long)
	}
	if detail("") != "" {
		t.Fatal("empty detail")
	}
}

// A program's own Status carries a bounded detail, whatever problem or error
// it comes from: the Status check refuses a longer one and the program's
// Status would then never be published.
func TestProgramDetailIsBounded(t *testing.T) {
	r := newSupervisorRig(t)
	long := strings.Repeat("a", object.MaxStatusDetail-1) + "\u00e9" + strings.Repeat("b", 100)
	r.d.programs["web"] = program{Name: "web", Enabled: true, Digest: specD1, Problem: long}
	p := r.web()
	if len(p.Detail) > object.MaxStatusDetail || !utf8.ValidString(p.Detail) || p.State != "failed" {
		t.Fatalf("%s detail of %d bytes, valid %v", p.State, len(p.Detail), utf8.ValidString(p.Detail))
	}
	// The cut keeps the start of the text, up to the room there is.
	if !strings.HasPrefix(long, p.Detail) || len(p.Detail) < object.MaxStatusDetail-3 {
		t.Fatalf("the detail was not kept: %d bytes", len(p.Detail))
	}
	raw, _ := json.Marshal(p)
	var body object.StatusBody
	if err := json.Unmarshal(raw, &body); err != nil || len(body.Detail) > object.MaxStatusDetail {
		t.Fatalf("%v, %d bytes", err, len(body.Detail))
	}
}

// Specs are digests: a report with anything else is cut to no spec.
const (
	specD0 = "sha256:0000000000000000000000000000000000000000000000000000000000000000"
	specD1 = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
	specD2 = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
)
