//go:build owntest

package own

import (
	"bytes"
	"fmt"
	"os"
	"runtime"
	"runtime/pprof"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// This file is the scheduler of the owntest suites: it runs the real code
// with each racing event as an actor that parks at the code's named yield
// points (see yield_on.go), and explores every order of the actors' steps by
// replaying the trial with each choice in turn (a depth first walk over the
// choices, like a stateless model checker). The orders are counted by the
// walk, not by hand.
//
// A yield is credited to the goroutine that made it, not to whichever actor
// the scheduler last resumed. A goroutine that an actor starts (the function
// context.AfterFunc runs, a timer's) is a new actor made with spawn, so the
// order of what it does is explored too; a yield from a goroutine that is
// not an actor fails the trial.

// actor is one racing event: a body that parks at yield points, and
// optionally a condition for when it may run (an AfterFunc runs only after the
// context ended, and only if stop did not take it back).
type actor struct {
	name    string
	body    func()
	ready   func() bool
	resume  chan struct{}
	at      string // the park point it resumes from
	started bool
	done    bool
	panic   any
	async   bool // a goroutine that the scheduler did not start: it ends silently
}

type ev struct {
	a     *actor
	point string // "" when the body returned
}

type sched struct {
	actors []*actor
	events chan ev
	live   func(point string, actor string) bool // which yield points park for which actor; others are inert
	log    []string
	failed string
	byGid  sync.Map // goroutine id -> *actor

	// expecting is set by an actor that is about to start a goroutine it does
	// not control (context.AfterFunc's `go a.f()`): the first yield from a
	// goroutine that is not an actor is that one, and it arrives here.
	expecting atomic.Bool
	arrivals  chan *actor
	// expectGo says that the step of a about to run starts such a goroutine.
	expectGo func(a *actor) bool
	// afterStep, if set, runs after each step with the actor that ran it: the
	// harness's chance to let the kernel settle and to look at the far side.
	afterStep func(a *actor)
}

func newSched(live func(point, actor string) bool) *sched {
	return &sched{events: make(chan ev), live: live, arrivals: make(chan *actor)}
}

func (s *sched) add(name string, body func(), ready func() bool) *actor {
	a := &actor{name: name, body: body, ready: ready, resume: make(chan struct{}), at: "start"}
	s.actors = append(s.actors, a)
	return a
}

// gid is the calling goroutine's id (the owntest build may read it from the
// stack header).
func gid() uint64 {
	var buf [64]byte
	b := buf[:runtime.Stack(buf[:], false)]
	b = bytes.TrimPrefix(b, []byte("goroutine "))
	var n uint64 // parsed by hand: this runs at every yield of every trial
	for _, c := range b {
		if c < '0' || c > '9' {
			break
		}
		n = n*10 + uint64(c-'0')
	}
	return n
}

// hook is what the code under test calls at a yield point.
func (s *sched) hook(point string) {
	v, ok := s.byGid.Load(gid())
	var a *actor
	switch {
	case ok:
		a = v.(*actor)
	case s.expecting.CompareAndSwap(true, false):
		a = &actor{resume: make(chan struct{}), at: point, started: true, async: true}
		s.byGid.Store(gid(), a)
		s.arrivals <- a // the scheduler's next step of it resumes it
		<-a.resume
		return
	default:
		s.fail("a yield at %s from a goroutine that is not an actor\n%s", point, debugStack())
		return
	}
	if s.live != nil && !s.live(point, a.name) {
		return
	}
	s.events <- ev{a, point}
	<-a.resume
}

func (s *sched) step(a *actor) {
	s.log = append(s.log, a.name+"@"+a.at)
	if !a.started {
		a.started = true
		go func() {
			s.byGid.Store(gid(), a)
			<-a.resume
			defer func() {
				a.panic = recover()
				a.done = true
				s.events <- ev{a, ""}
			}()
			a.body()
		}()
	}
	expect := s.expectGo != nil && s.expectGo(a)
	if expect {
		s.expecting.Store(true)
	}
	a.resume <- struct{}{}
	if a.async && strings.HasSuffix(a.at, ":after") {
		a.done = true // what is left of it is a return
		if s.afterStep != nil {
			s.afterStep(a)
		}
		return
	}
	// The step ends with the actor's next park (or its end), and, if it
	// started a goroutine that the scheduler does not control, with that
	// goroutine's first yield: both are waited for, so the new actor appears at
	// a fixed place in the order whichever is quicker.
	gotEvent, gotArrival := false, !expect
	bound := time.NewTimer(10 * time.Second) // testwait:ok the safety net of the scheduler: a blocked actor ends the run with the order and the stacks
	defer bound.Stop()
	for !gotEvent || !gotArrival {
		select {
		case e := <-s.events:
			if e.a != a {
				s.die("the event of %s arrived while %s ran", e.a.name, a.name)
			}
			if e.point != "" {
				a.at = e.point
			}
			if a.panic != nil {
				s.fail("%s panicked: %v", a.name, a.panic)
			}
			gotEvent = true
		case g := <-s.arrivals:
			g.name = fmt.Sprintf("go#%d", len(s.actors))
			s.actors = append(s.actors, g)
			gotArrival = true
		case <-bound.C:
			s.die("%s blocked after %s (started a goroutine: %v)", a.name, a.at, expect)
		}
	}
	if s.afterStep != nil {
		s.afterStep(a)
	}
}

// die ends the run at once, with the order so far and every stack: a blocked
// actor may hold a lock that unwinding would wait for, so this does not unwind.
func (s *sched) die(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "scheduler: %s\norder so far: %s\n", fmt.Sprintf(format, args...), s.order())
	_ = pprof.Lookup("goroutine").WriteTo(os.Stderr, 2)
	os.Exit(1)
}

func (s *sched) fail(format string, args ...any) {
	if s.failed == "" {
		s.failed = fmt.Sprintf(format, args...)
	}
}

// run steps the actors in the order that pick chooses, until none can.
func (s *sched) run(pick picker) {
	for {
		var run []*actor
		for _, a := range s.actors {
			if !a.done && (a.ready == nil || a.ready()) {
				run = append(run, a)
			}
		}
		if len(run) == 0 {
			return
		}
		sig := make([]string, len(run))
		for i, a := range run {
			sig[i] = a.name + "@" + a.at
		}
		s.step(run[pick(len(run), strings.Join(sig, ","))])
	}
}

// idx is the position in the order of the step that resumed actor from point,
// or -1 if that step did not run.
func (s *sched) idx(step string) int {
	for i, l := range s.log {
		if l == step {
			return i
		}
	}
	return -1
}

func (s *sched) order() string { return strings.Join(s.log, " ") }

// explore runs trial once per order and returns how many it ran. trial gets a
// chooser to hand to sched.run and says whether the order satisfied the
// contracts; the walk stops at the first order that did not. Each choice is
// stored with the number of options it was made among, and a replay that finds
// a different number has diverged: that is a failure, not a different walk.
func explore(t testing.TB, trial func(pick picker) (ok bool)) (orders int, ok bool) {
	type choice struct {
		at, of int
		sig    string // who was runnable, at which point: what the replay must find again
	}
	var prefix []choice
	for {
		var chosen []choice
		diverged := ""
		pick := func(n int, sig string) int {
			d := len(chosen)
			c := choice{0, n, sig}
			if d < len(prefix) {
				if prefix[d].of != n || prefix[d].sig != sig {
					diverged = fmt.Sprintf("choice %d: first run saw %q, replay saw %q", d, prefix[d].sig, sig)
				}
				c.at = prefix[d].at
			}
			if c.at >= n {
				c.at = 0
				diverged = "a recorded choice is out of range"
			}
			chosen = append(chosen, c)
			return c.at
		}
		orders++
		if !trial(pick) {
			return orders, false
		}
		if diverged != "" {
			t.Errorf("a replay diverged from the first run (the trial is not deterministic): %s", diverged)
			return orders, false
		}
		i := len(chosen) - 1
		for i >= 0 && chosen[i].at+1 >= chosen[i].of {
			i--
		}
		if i < 0 {
			return orders, true
		}
		prefix = append(append([]choice(nil), chosen[:i]...), choice{chosen[i].at + 1, chosen[i].of, chosen[i].sig})
	}
}

// picker chooses among n runnable actors, described by sig.
type picker func(n int, sig string) int

type recordTB struct {
	testing.TB
	errs []string
}

func (r *recordTB) Errorf(format string, args ...any) {
	r.errs = append(r.errs, fmt.Sprintf(format, args...))
}

// A replay that finds another number of options than the walk recorded has
// diverged: the walk reports it instead of exploring something else.
func TestExploreFailsOnANondeterministicReplay(t *testing.T) {
	r := &recordTB{TB: t}
	runs := 0
	_, ok := explore(r, func(pick picker) bool {
		runs++
		pick(2, fmt.Sprint("a", runs%2)) // who is runnable changes between runs
		return true
	})
	if ok || len(r.errs) != 1 {
		t.Fatalf("explore = %v with %d errors, want a failure", ok, len(r.errs))
	}
	// And a deterministic trial is walked completely: 2 x 3 orders.
	orders, ok := explore(r, func(pick picker) bool { pick(2, "x"); pick(3, "y"); return true })
	if !ok || orders != 6 {
		t.Fatalf("explore walked %d orders, ok=%v, want 6", orders, ok)
	}
}

func debugStack() string { b := make([]byte, 4096); return string(b[:runtime.Stack(b, false)]) }
