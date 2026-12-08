package supapi

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) now() time.Time  { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *fakeClock) set(t time.Time) { c.mu.Lock(); c.t = t; c.mu.Unlock() }

type observeRig struct {
	t     *testing.T
	s     *Server
	c     *supervisor.Client
	clock *fakeClock
	ctx   context.Context
	sock  string
	token string
}

func newObserveRig(t *testing.T) *observeRig { return newObserveRigWith(t, nil) }

func newObserveRigWith(t *testing.T, onStatus func([]supervisor.Status)) *observeRig {
	t.Helper()
	ln, err := net.Listen("unix", filepath.Join(t.TempDir(), "s.sock"))
	if err != nil {
		t.Fatal(err)
	}
	token := supervisor.Nonce()
	clock := &fakeClock{t: time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)}
	s := New(Config{Mesh: "mesh", Token: token, Launch: supervisor.Nonce(), Now: clock.now, OnStatus: onStatus})
	s.SetDesired(nil)
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	go s.Serve(ctx, ln)
	sock := ln.Addr().String()
	c := supervisor.NewClient(sock)
	t.Cleanup(func() { c.Close() })
	if _, err := c.Handshake(ctx, supervisor.Handshake{Name: "exec", Backend: "exec", Contract: supervisor.Contract, Token: token}); err != nil {
		t.Fatal(err)
	}
	return &observeRig{t, s, c, clock, ctx, sock, token}
}

// pass is one supervisor pass: it asks for the desired Programs at begin,
// and its report arrives at end.
func (r *observeRig) pass(begin, end time.Duration, st ...supervisor.Status) {
	r.t.Helper()
	base := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	r.clock.set(base.Add(begin))
	var desired supervisor.Desired
	if err := r.c.Do(r.ctx, http.MethodGet, "desired", nil, &desired); err != nil {
		r.t.Fatal(err)
	}
	r.put(end, st...)
}

func (r *observeRig) put(end time.Duration, st ...supervisor.Status) {
	r.t.Helper()
	r.clock.set(time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC).Add(end))
	if st == nil {
		st = []supervisor.Status{}
	}
	if err := r.c.Do(r.ctx, http.MethodPut, "status", supervisor.StatusReport{Instances: st}, nil); err != nil {
		r.t.Fatal(err)
	}
}

func (r *observeRig) ran(st supervisor.Status) (time.Duration, bool) {
	_, o := r.s.Report()
	v, ok := o.Seen(st)
	return v.Ran, ok
}

func run(pid int, since time.Time, errText string) supervisor.Status {
	return supervisor.Status{ID: "web", Instance: "i1", Launch: supervisor.Nonce(), Current: true, State: supervisor.StateRunning,
		PID: pid, Since: since, Spec: specD1, Error: errText}
}

func TestObservedRunsCountOnlyWhatTheServerSaw(t *testing.T) {
	r := newObserveRig(t)
	// The supervisor claims a start long ago; the server has seen nothing.
	web := run(7, time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC), "")
	ms := time.Millisecond

	// First sighting: arrived at 1000ms. Nothing has been seen for a duration yet.
	r.pass(900*ms, 1000*ms, web)
	if d, ok := r.ran(web); !ok || d != 0 {
		t.Fatalf("first sighting: %v %v", d, ok)
	}
	// The next pass began at 3000ms and reported at 3500ms: seen running
	// at 3000ms at the latest start, so 2000ms.
	r.pass(3000*ms, 3500*ms, web)
	if d, ok := r.ran(web); !ok || d != 2000*ms {
		t.Fatalf("second report: %v %v, want 2s (to the start of its pass)", d, ok)
	}
	// A report that carries an error re-sends what was last known: it is
	// no sighting, however late it arrives.
	r.pass(9000*ms, 9500*ms, run(7, web.Since, "inspect failed"))
	if d, ok := r.ran(web); !ok || d != 2000*ms {
		t.Fatalf("after an error report: %v %v, want 2s still", d, ok)
	}
	// An error report for a run never seen is not a sighting either.
	if d, ok := r.ran(run(8, web.Since, "")); ok {
		t.Fatalf("an unseen run counted: %v", d)
	}
	// Seen again error-free: the same run goes on counting.
	r.pass(10000*ms, 10100*ms, web)
	if d, _ := r.ran(web); d != 9000*ms {
		t.Fatalf("seen again: %v, want 9s", d)
	}
}

func TestObservedRunsStartOverWhenTheRunChanges(t *testing.T) {
	r := newObserveRig(t)
	ms := time.Millisecond
	since := time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC)
	web := run(7, since, "")
	r.pass(0, 100*ms, web)
	r.pass(5000*ms, 5100*ms, web)
	if d, _ := r.ran(web); d != 4900*ms {
		t.Fatalf("ran %v, want 4.9s (from the first report to the second pass)", d)
	}
	// Restarted: another PID, same reported start (a coarse clock).
	again := run(9, since, "")
	r.pass(5200*ms, 5300*ms, again)
	if d, ok := r.ran(again); !ok || d != 0 {
		t.Fatalf("restarted run: %v %v", d, ok)
	}
	if _, ok := r.ran(web); ok {
		t.Fatal("the old run was kept")
	}
	// Not running in a report, then running again: a new run, from scratch.
	r.pass(6000*ms, 6100*ms, supervisor.Status{ID: "web", Instance: "i1", Launch: supervisor.Nonce(), State: supervisor.StateFailed, Spec: specD1})
	if _, ok := r.ran(again); ok {
		t.Fatal("a failed report kept the run")
	}
	r.pass(7000*ms, 7100*ms, again)
	if d, _ := r.ran(again); d != 0 {
		t.Fatalf("after a gap: %v, want 0", d)
	}
}

// A supervisor that does not ask for the desired Programs before each report
// is measured from its previous report instead: still never longer than seen.
func TestObservedRunsWithoutAPassStartUseThePreviousReport(t *testing.T) {
	r := newObserveRig(t)
	ms := time.Millisecond
	web := run(7, time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC), "")
	r.put(1000*ms, web)
	r.put(4000*ms, web)
	if d, _ := r.ran(web); d != 0 {
		t.Fatalf("ran %v, want 0: the report before it had it running 0s ago, the 3s between were not seen", d)
	}
	r.put(6000*ms, web)
	if d, _ := r.ran(web); d != 3000*ms {
		t.Fatalf("ran %v, want 3s", d)
	}
}

// A run is its instance, PID, start and spec together: a change in any of
// them is another run, seen from scratch.
func TestObservedRunIdentityIsEveryField(t *testing.T) {
	ms := time.Millisecond
	since := time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC)
	base := run(7, since, "")
	changes := map[string]supervisor.Status{}
	other := base
	other.Instance = "i2"
	changes["instance"] = other
	other = base
	other.Since = since.Add(time.Second)
	changes["start"] = other
	other = base
	other.Spec = specD2
	changes["spec"] = other
	other = base
	other.PID = 8
	changes["pid"] = other
	for field, next := range changes {
		r := newObserveRig(t)
		r.pass(0, 100*ms, base)
		r.pass(5000*ms, 5100*ms, next)
		if d, ok := r.ran(next); !ok || d != 0 {
			t.Errorf("a changed %s was not a new run: %v %v", field, d, ok)
		}
		if _, ok := r.ran(base); ok {
			t.Errorf("the run before a changed %s was kept", field)
		}
	}
}

// A report that has the same process as starting (its registration was
// refused) between two running ones breaks the run.
func TestObservedRunBrokenByAStartingReport(t *testing.T) {
	r := newObserveRig(t)
	ms := time.Millisecond
	web := run(7, time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC), "")
	starting := web
	starting.State, starting.Current = supervisor.StateStarting, false
	r.pass(0, 100*ms, web)
	r.pass(2000*ms, 2100*ms, starting)
	r.pass(4000*ms, 4100*ms, web)
	if d, _ := r.ran(web); d != 0 {
		t.Fatalf("ran %v across a starting report, want 0", d)
	}
}

// Each session's pass starts after its own last report: a stale report from
// an old connection does not take the time of another session's report as
// the start of its pass.
func TestObservedRunsUseEachSessionsOwnPassStart(t *testing.T) {
	ms := time.Millisecond
	r := newObserveRig(t)
	web := run(7, time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC), "")
	other := r.secondSession()
	defer other.Close()
	r.pass(0, 100*ms, web) // session A sees it first
	// Session A begins a slow pass at 200ms, and session B reports a pass
	// of its own, begun at 8900ms, at 9000ms; then A's report arrives.
	r.clock.set(time.Date(2026, 12, 6, 10, 0, 0, 200_000_000, time.UTC))
	if err := r.c.Do(r.ctx, http.MethodGet, "desired", nil, &supervisor.Desired{}); err != nil {
		t.Fatal(err)
	}
	r.clock.set(time.Date(2026, 12, 6, 10, 0, 8, 900_000_000, time.UTC))
	if err := other.Do(r.ctx, http.MethodGet, "desired", nil, &supervisor.Desired{}); err != nil {
		t.Fatal(err)
	}
	r.clock.set(time.Date(2026, 12, 6, 10, 0, 9, 0, time.UTC))
	if err := other.Do(r.ctx, http.MethodPut, "status", supervisor.StatusReport{Instances: []supervisor.Status{web}}, nil); err != nil {
		t.Fatal(err)
	}
	r.put(9500*ms, web)
	if d, _ := r.ran(web); d != 8800*ms {
		// B's pass start (8900ms) is the latest, and the record only grows:
		// A's own pass began at 200ms, which would not move it.
		t.Fatalf("ran %v, want 8.8s (first sighting to the latest pass start)", d)
	}
}

func (r *observeRig) secondSession() *supervisor.Client {
	r.t.Helper()
	c := supervisor.NewClient(r.sock)
	if _, err := c.Handshake(r.ctx, supervisor.Handshake{Name: "exec", Backend: "exec", Contract: supervisor.Contract, Token: r.token}); err != nil {
		r.t.Fatal(err)
	}
	return c
}

// A new session's first report, with no pass start known, may start a run
// but must not stretch one an earlier session saw: the program may have
// stopped in between.
func TestObservedRunNotStretchedByAReconnectWithoutAPassStart(t *testing.T) {
	ms := time.Millisecond
	r := newObserveRig(t)
	web := run(7, time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC), "")
	r.pass(0, 100*ms, web)
	other := r.secondSession()
	defer other.Close()
	r.clock.set(time.Date(2026, 12, 6, 10, 0, 20, 0, time.UTC))
	if err := other.Do(r.ctx, http.MethodPut, "status", supervisor.StatusReport{Instances: []supervisor.Status{web}}, nil); err != nil {
		t.Fatal(err)
	}
	if d, ok := r.ran(web); !ok || d != 0 {
		t.Fatalf("ran %v %v after a report with no known pass start, want 0", d, ok)
	}
	// A run first seen by such a report starts at its arrival.
	fresh := run(8, web.Since, "")
	if err := other.Do(r.ctx, http.MethodPut, "status", supervisor.StatusReport{Instances: []supervisor.Status{fresh}}, nil); err != nil {
		t.Fatal(err)
	}
	if d, ok := r.ran(fresh); !ok || d != 0 {
		t.Fatalf("new run %v %v", d, ok)
	}
}

// A process keeps its first sighting when it is reported under another spec;
// a run has its own.
func TestObservedProcessFirstSeenSurvivesASpecChange(t *testing.T) {
	ms := time.Millisecond
	r := newObserveRig(t)
	base := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	old := run(7, time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC), "")
	old.Spec = specD0
	relabelled := old
	relabelled.Spec = specD1
	r.pass(900*ms, 1000*ms, old)
	r.pass(2900*ms, 3000*ms, relabelled)
	r.pass(4900*ms, 5000*ms, relabelled)
	_, o := r.s.Report()
	seen, ok := o.Seen(relabelled)
	if !ok {
		t.Fatal("run not seen")
	}
	if !seen.First.Equal(base.Add(1000 * ms)) {
		t.Fatalf("process first seen %v, want the first report of the process", seen.First)
	}
	if !seen.FirstRun.Equal(base.Add(3000 * ms)) {
		t.Fatalf("run first seen %v, want the first report under its spec, not the latest", seen.FirstRun)
	}
	if seen.Ran != 1900*ms {
		t.Fatalf("ran %v", seen.Ran)
	}
}

// One long error cannot fail the Statuses the mesh reads, nor hide the rest
// of the report: it is cut to MaxStatusText on a character boundary.
func TestInstanceStatusTextIsCutNotRefused(t *testing.T) {
	r := newObserveRig(t)
	// A character straddles the bound in both texts: the cut must back off
	// to a boundary, keep the start of the text and end in the marker.
	longErr := strings.Repeat("a", MaxStatusText-3) + "\u00e9 and then some"
	longReason := strings.Repeat("b", MaxStatusText-4) + strings.Repeat("\u00e9", 5000)
	web := run(7, time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC), longErr)
	web.LastExit = &supervisor.Exit{Reason: longReason}
	other := run(8, web.Since, "")
	other.ID = "db"
	r.pass(0, 100*time.Millisecond, web, other)
	got := r.s.Instances()
	if len(got) != 2 {
		t.Fatalf("the report was refused: %d instances", len(got))
	}
	if MaxStatusText != 512 {
		t.Fatalf("the documented bound is 512 bytes, it is %d", MaxStatusText)
	}
	for _, c := range []struct{ name, got, in string }{
		{"error", got[0].Error, longErr},
		{"reason", got[0].LastExit.Reason, longReason},
	} {
		if len(c.got) > MaxStatusText || !utf8.ValidString(c.got) || !strings.HasSuffix(c.got, "...") {
			t.Fatalf("%s: %d bytes, valid %v, ends %q", c.name, len(c.got), utf8.ValidString(c.got), c.got[len(c.got)-3:])
		}
		// What is kept is the start of the text, nearly all the room.
		if kept := strings.TrimSuffix(c.got, "..."); !strings.HasPrefix(c.in, kept) || len(kept) < MaxStatusText-3-3 {
			t.Fatalf("%s: kept %d bytes, which are not the start of the text", c.name, len(kept))
		}
	}
	// The SDK's own cut (512 bytes and its marker) is kept as it is.
	sdk := strings.Repeat("x", MaxStatusText) + "..."
	if cutText(sdk) != sdk || cutText("short") != "short" || cutText("") != "" {
		t.Fatal("a text within the bound, or the SDK's cut, was changed")
	}
}

func TestInstanceSignalAndSpecAreBounded(t *testing.T) {
	r := newObserveRig(t)
	web := run(7, time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC), "")
	web.LastExit = &supervisor.Exit{Signal: strings.Repeat("\u00e9", 150000)}
	web.Spec = strings.Repeat("s", 300<<10)
	ok := run(8, web.Since, "")
	ok.ID, ok.Instance = "db", "i1"
	ok.LastExit = &supervisor.Exit{Signal: "SIGKILL"}
	r.pass(0, 100*time.Millisecond, web, ok)
	got := r.s.Instances()
	if len(got) != 2 {
		t.Fatalf("the report was refused: %d instances", len(got))
	}
	if sig := got[0].LastExit.Signal; len(sig) == 0 || len(sig) > MaxSignalText || !utf8.ValidString(sig) {
		t.Fatalf("signal of %d bytes", len(sig))
	}
	if got[0].Spec != "" {
		t.Fatalf("a spec that is no digest was kept (%d bytes)", len(got[0].Spec))
	}
	if got[1].LastExit.Signal != "SIGKILL" || got[1].Spec != specD1 {
		t.Fatalf("a good entry was changed: %+v", got[1])
	}
}

// Nothing in an accepted report is dropped: Warren tracks every live
// instance and cleans up every ended one, so it must see all of them, however
// many there are and whatever Current and Since say.
func TestReportKeepsEveryInstance(t *testing.T) {
	var got []supervisor.Status
	r := newObserveRigWith(t, func(st []supervisor.Status) { got = st })
	base := time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC)
	// A running instance that says neither Current nor Since, among many
	// stopped ones with a Since, and 40 ended ones (Warren was away).
	var report []supervisor.Status
	for i := 1; i <= 40; i++ {
		report = append(report, supervisor.Status{ID: "web", Instance: fmt.Sprintf("i%d", i), Launch: supervisor.Nonce(), State: supervisor.StateStopped, Since: base.Add(time.Duration(i) * time.Second)})
		report = append(report, supervisor.Status{ID: "web", Instance: fmt.Sprintf("i%d", 1000+i), Launch: supervisor.Nonce(), State: supervisor.StateEnded})
	}
	report = append(report, supervisor.Status{ID: "web", Instance: "i100", Launch: supervisor.Nonce(), State: supervisor.StateRunning, Spec: specD1})
	r.pass(0, 100*time.Millisecond, report...)
	if len(got) != len(report) {
		t.Fatalf("Warren was told of %d of %d entries", len(got), len(report))
	}
	if n := len(r.s.Instances()); n != 41 {
		t.Fatalf("%d instances that have not ended, want 41", n)
	}
	if rep := r.s.Status()["web"]; rep.Instance != "i100" {
		t.Fatalf("the program is represented by %s, not by its running instance", rep.Instance)
	}
}

func TestReportOverTheEntryLimitIsRefused(t *testing.T) {
	r := newObserveRig(t)
	var report []supervisor.Status
	for i := 0; i <= MaxReportEntries; i++ {
		report = append(report, supervisor.Status{ID: fmt.Sprintf("p%d", i), State: supervisor.StateStopped})
	}
	if validStatus(report) || !validStatus(report[:MaxReportEntries]) {
		t.Fatal("the entry limit is not the bound of a valid report")
	}
	if err := r.c.Do(r.ctx, http.MethodPut, "status", supervisor.StatusReport{Instances: report}, nil); err == nil {
		t.Fatal("an over-long report was accepted")
	}
}

func TestShortTextWithInvalidBytesIsSanitized(t *testing.T) {
	if got := cutText("a\xffb"); got != "a\uFFFDb" {
		t.Fatalf("%q", got)
	}
}

// Specs are digests: a report with anything else is cut to no spec.
const (
	specD0 = "sha256:0000000000000000000000000000000000000000000000000000000000000000"
	specD1 = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
	specD2 = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
)

// The current instance represents the program even when a live one is not
// current: Current is the supervisor's own routing choice.
func TestCurrentRepresentsOverALiveInstance(t *testing.T) {
	base := time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC)
	cur := supervisor.Status{ID: "web", Instance: "i1", State: supervisor.StateFailed, Current: true, Since: base}
	live := supervisor.Status{ID: "web", Instance: "i2", State: supervisor.StateRunning, Since: base.Add(time.Hour)}
	for _, order := range [][]supervisor.Status{{cur, live}, {live, cur}} {
		if rep := Representatives(order)["web"]; rep.Instance != "i1" {
			t.Fatalf("%s represents the program, not its current instance", rep.Instance)
		}
	}
}

// A refused report is logged at warning level, once a minute.
func TestRefusedReportIsLogged(t *testing.T) {
	var logs strings.Builder
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	s := New(Config{Mesh: "m", Log: slog.New(slog.NewTextHandler(&logs, nil)), Now: func() time.Time { return now }})
	for range 20 {
		s.logRefused(5000)
		now = now.Add(time.Second)
	}
	if n := strings.Count(logs.String(), "refused a supervisor status report"); n != 1 || !strings.Contains(logs.String(), "WARN") {
		t.Fatalf("%d lines: %s", n, logs.String())
	}
	now = now.Add(time.Minute)
	s.logRefused(5000)
	if n := strings.Count(logs.String(), "refused a supervisor status report"); n != 2 {
		t.Fatalf("%d lines after the interval", n)
	}
}
