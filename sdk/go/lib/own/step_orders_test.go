//go:build owntest

package own

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// tctx is a context built from the documented contract and no more: Err is
// non-nil once Done is closed, an AfterFunc runs at most once and after Done
// closes, and stop reports false once the function has started. Nothing says
// stop must report false after Done closed, so here it reports true until the
// scheduler runs the function: the weakest context that the documentation
// allows, and the one that exposed Step's old check. context.AfterFunc uses
// this method when a context has one.
type tctx struct {
	mu        sync.Mutex
	done      chan struct{}
	err       error
	cancelled bool
	af        func()
	started   bool
	stopped   bool
}

func newTctx() *tctx { return &tctx{done: make(chan struct{})} }

func (*tctx) Deadline() (time.Time, bool) { return time.Time{}, false }
func (*tctx) Value(any) any               { return nil }
func (c *tctx) Done() <-chan struct{}     { return c.done }
func (c *tctx) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

func (c *tctx) cancel() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.err = context.Canceled
	c.cancelled = true
	close(c.done)
}

func (c *tctx) AfterFunc(f func()) (stop func() bool) {
	c.mu.Lock()
	c.af = f
	c.mu.Unlock()
	return func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.started || c.stopped {
			return false
		}
		c.stopped = true
		return true
	}
}

func (c *tctx) isCancelled() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cancelled
}

// afReady: the function is registered, the context ended and stop did not take it.
func (c *tctx) afReady() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.af != nil && c.cancelled && !c.started && !c.stopped
}

// runAF starts the function as context does, on a goroutine of its own (the
// stdlib's wrapper makes it), and takes that goroutine in as an actor.
func (c *tctx) runAF() {
	c.mu.Lock()
	c.started = true
	f := c.af
	c.mu.Unlock()
	f()
}

// fakeTimer is a Step's timer that the scheduler fires.
type fakeTimer struct {
	mu      sync.Mutex
	f       func()
	fired   bool
	stopped bool
}

func (t *fakeTimer) Stop() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.fired || t.stopped {
		return false
	}
	t.stopped = true
	return true
}

func (t *fakeTimer) ready() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return !t.fired && !t.stopped
}

func (t *fakeTimer) fire() {
	t.mu.Lock()
	t.fired = true
	f := t.f
	t.mu.Unlock()
	f() // a timer's function runs on a goroutine of the runtime's: here on the timer actor's
}

// stepConn is a connection that is not a socket: it has a deadline, which can
// be made to fail (a layer that has none), and a half close.
type stepConn struct {
	net.Conn
	mu       sync.Mutex
	failDL   bool
	deadline time.Time
}

func (c *stepConn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failDL {
		return errors.New("no deadline")
	}
	c.deadline = t
	return nil
}
func (c *stepConn) SetReadDeadline(t time.Time) error  { return c.SetDeadline(t) }
func (c *stepConn) SetWriteDeadline(t time.Time) error { return c.SetDeadline(t) }
func (c *stepConn) Close() error                       { return nil }
func (c *stepConn) CloseWrite() error                  { return nil }
func (c *stepConn) Read([]byte) (int, error)           { return 0, os.ErrDeadlineExceeded }
func (c *stepConn) Write([]byte) (int, error)          { return 0, os.ErrDeadlineExceeded }

// stepScenarios are the sets of racing events present in a run (X the cancel,
// with the AfterFunc and the goroutine it starts; T the timer; I an Interrupt;
// C a Close; W a CloseWrite). Each set is explored in every order. They stop at
// pairs, because the orders grow with the factorial of the steps (a triple with
// an Interrupt is over a million per configuration), and for this argument:
// Step's decisions read three things, whether the context ended (Err and
// stop), whether the timer ran (Stop), and, through the checks after each
// order, whether the connection was interrupted. Each decision is made by one
// check that reads one of them; the cancel and the timer are the only two
// writers that a decision reads (XT is a scenario), and an Interrupt or Close
// is a writer of the third, whose effect on Step is a flag that no decision of
// Step reads (XI, XC, TI, TC, IW, CW are scenarios). A bug that needed three
// writers to meet would need a check that reads two things written by two
// different events and a third that changes the answer, and no check of Step
// has that shape. The argument is not a proof, and a Step that grows such a
// check should add the triple. Deadline mode (d>0 with a deadline that works)
// runs single events only: it differs from d=0 in the deadline that the fake
// holds and in the error f may return, and the larger scenarios race the
// same steps in both.
var stepScenarios = []string{"", "X", "T", "I", "C", "W",
	"XI", "XC", "XW", "XT", "TI", "TC", "TW", "IW", "CW"}

// Step under every order of its racing events: the context ending (Done
// closing, the AfterFunc running or stop taking it back), the timer, f
// returning, an outside Interrupt or Close, an outside CloseWrite, each
// present or absent, and each yield point inside Step. The contracts after
// each order are Step's documented ones.
func TestStepUnderEveryOrder(t *testing.T) {
	boom := errors.New("boom")
	var total atomic.Int64
	type dmode struct {
		name   string
		d      time.Duration
		failDL bool
	}
	for _, live := range []bool{false, true} {
		for _, dm := range []dmode{{"d=0", 0, false}, {"d>0 deadline", time.Hour, false}, {"d>0 timer", time.Hour, true}} {
			fresults := []error{nil, boom}
			if dm.d > 0 && !dm.failDL {
				fresults = append(fresults, os.ErrDeadlineExceeded) // what a socket's deadline makes f return
			}
			for _, fres := range fresults {
				for _, sc := range stepScenarios {
					X, I, C, W, T := strings.Contains(sc, "X"), strings.Contains(sc, "I"), strings.Contains(sc, "C"), strings.Contains(sc, "W"), strings.Contains(sc, "T")
					// The deadline mode differs from d=0 only in what f sees, so the
					// larger scenarios run it with the timer mode and d=0 alone.
					if len(sc) > 1 && dm.d > 0 && !dm.failDL {
						continue
					}
					if X && !live || T && !dm.failDL {
						continue
					}
					name := fmt.Sprintf("live=%v/%s/f=%v/X=%v I=%v C=%v W=%v T=%v", live, dm.name, fres, X, I, C, W, T)
					cfg := stepCfg{live: live, d: dm.d, failDL: dm.failDL, fres: fres, X: X, I: I, C: C, W: W, T: T}
					t.Run(name, func(t *testing.T) {
						t.Parallel()
						n, ok := explore(t, func(pick picker) bool { return cfg.trial(t, pick) })
						total.Add(int64(n))
						if !ok {
							t.FailNow()
						}
					})
				}
			}
		}
	}
	t.Cleanup(func() { t.Logf("Step: %d orders explored", total.Load()) })
}

type stepCfg struct {
	live, failDL, X, I, C, W, T bool
	d                           time.Duration
	fres                        error
}

func (cfg stepCfg) trial(t *testing.T, pick picker) bool {
	// Step's own interrupt at its end is atomic, as is the outside Interrupt or
	// Close past its start; the goroutine that the AfterFunc starts is explored
	// step by step (and the yields of the outside CloseWrite are not live here:
	// the TCP suite explores them).
	sch := newSched(func(p, who string) bool {
		switch {
		case p == "f" || strings.HasPrefix(p, "step:"):
			return true
		case strings.HasPrefix(p, "interrupt:") || strings.HasPrefix(p, "close:"):
			return who == "I" || who == "C" || strings.HasPrefix(who, "go#")
		}
		return false
	})
	fc := &stepConn{failDL: cfg.failDL}
	c := Wrap(fc)
	schedulers.Store(c.s, sch.hook)
	var ft *fakeTimer
	timers.Store(c.s, func(_ time.Duration, f func()) stopper { ft = &fakeTimer{f: f}; return ft })
	var ctx context.Context = context.Background()
	var tc *tctx
	if cfg.live {
		tc = newTctx()
		ctx = tc
	}
	var res error
	var fRan bool
	sch.add("S", func() {
		res = c.Step(ctx, cfg.d, func() error { fRan = true; sch.hook("f"); return cfg.fres })
	}, nil)
	if cfg.X {
		sch.add("X", tc.cancel, nil)
	}
	if cfg.live {
		sch.add("AF", func() { tc.runAF() }, tc.afReady)
	}
	if cfg.T {
		sch.add("T", func() { ft.fire() }, func() bool { return ft != nil && ft.ready() })
	}
	if cfg.I {
		sch.add("I", c.Interrupt, nil)
	}
	if cfg.C {
		sch.add("C", func() { _ = c.Close() }, nil)
	}
	if cfg.W {
		sch.add("W", func() { _ = c.CloseWrite() }, nil)
	}
	sch.expectGo = func(a *actor) bool {
		return a.name == "AF" || a.name == "S" && a.at == "step:begun" && tc != nil && tc.isCancelled()
	}
	sch.run(pick)
	schedulers.Delete(c.s)
	timers.Delete(c.s)
	defer c.Close()
	if sch.failed == "" {
		cfg.check(sch, c, fc, res, fRan)
	}
	if sch.failed != "" {
		t.Errorf("%s\norder: %s\nStep returned %v", sch.failed, sch.order(), res)
		return false
	}
	return true
}

func (cfg stepCfg) check(sch *sched, c *Conn, fc *stepConn, res error, fRan bool) {
	ix := sch.idx("X@start")
	start := sch.idx("S@start")
	fret := sch.idx("S@f")
	final := sch.idx("S@step:stop-called") // the step that decides
	// The context ended before f returned (or before Step began): Step
	// reports it, whatever f returned.
	if ix >= 0 && (fret >= 0 && ix < fret || !fRan && ix < start) && !errors.Is(res, context.Canceled) {
		sch.fail("the context ended before f returned, and Step did not report it")
	}
	if fRan && errors.Is(res, context.Canceled) && !c.s.intr.Load() {
		sch.fail("Step reported the cancel but left the connection usable")
	}
	// The timer ran before Step stopped it: that is a timeout.
	it := sch.idx("T@start")
	if it >= 0 && fret >= 0 && it < sch.idx("S@step:f-returned") && res == nil {
		sch.fail("the timer ran before f returned, and Step reported success")
	}
	// Otherwise f's own result is Step's.
	timerFirst := it >= 0 && it < sch.idx("S@step:f-returned")
	if fRan && !timerFirst && (ix < 0 || ix > final) {
		if cfg.fres == nil && res != nil {
			sch.fail("f returned nil and Step returned %v", res)
		}
		if cfg.fres != nil && !errors.Is(res, cfg.fres) {
			sch.fail("f returned %v and Step returned %v", cfg.fres, res)
		}
	}
	if errors.Is(res, os.ErrDeadlineExceeded) && !c.s.intr.Load() {
		sch.fail("Step timed out and left the connection usable")
	}
	if c.s.intr.Load() {
		select {
		case <-c.Done():
		default:
			sch.fail("interrupted but Done is open")
		}
		if _, err := c.Read(make([]byte, 1)); !errors.Is(err, ErrInterrupted) {
			sch.fail("Read after an interrupt = %v", err)
		}
		if _, err := c.Write([]byte{1}); !errors.Is(err, ErrInterrupted) {
			sch.fail("Write after an interrupt = %v", err)
		}
		if err := c.Step(context.Background(), 0, func() error { return nil }); !errors.Is(err, ErrInterrupted) {
			sch.fail("Step after an interrupt = %v", err)
		}
	} else {
		if err := c.Step(context.Background(), 0, func() error { return nil }); err != nil {
			sch.fail("the next Step failed: %v", err)
		}
		if res == nil && cfg.d > 0 && !cfg.failDL {
			fc.mu.Lock()
			dl := fc.deadline
			fc.mu.Unlock()
			if !dl.IsZero() {
				sch.fail("Step succeeded and left a deadline on the connection")
			}
		}
	}
}
