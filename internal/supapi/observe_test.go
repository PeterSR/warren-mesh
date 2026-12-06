package supapi

import (
	"context"
	"net"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/supervisor"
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
}

func newObserveRig(t *testing.T) *observeRig {
	t.Helper()
	ln, err := net.Listen("unix", filepath.Join(t.TempDir(), "s.sock"))
	if err != nil {
		t.Fatal(err)
	}
	token := supervisor.Nonce()
	clock := &fakeClock{t: time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)}
	s := New(Config{Mesh: "mesh", Token: token, Launch: supervisor.Nonce(), Now: clock.now})
	s.SetDesired(nil)
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	go s.Serve(ctx, ln)
	c := supervisor.NewClient(filepath.Join(filepath.Dir(ln.Addr().String()), "s.sock"))
	t.Cleanup(func() { c.Close() })
	if _, err := c.Handshake(ctx, supervisor.Handshake{Name: "exec", Backend: "exec", Contract: supervisor.Contract, Token: token}); err != nil {
		t.Fatal(err)
	}
	return &observeRig{t, s, c, clock, ctx}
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
	return o.Ran(st)
}

func run(pid int, since time.Time, errText string) supervisor.Status {
	return supervisor.Status{ID: "web", Instance: "i1", Launch: supervisor.Nonce(), Current: true, State: supervisor.StateRunning,
		PID: pid, Since: since, Spec: "d1", Error: errText}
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
	r.pass(6000*ms, 6100*ms, supervisor.Status{ID: "web", Instance: "i1", Launch: supervisor.Nonce(), State: supervisor.StateFailed, Spec: "d1"})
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
