package own

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"
)

// Step runs f, one protocol step on c, with a deadline of d on the socket
// (d <= 0: none) and ctx's own timer and cancellation interrupting c. If ctx
// ends while f runs, c is interrupted and Step returns ctx.Err() whatever f
// returned, so "cancelled just as it worked" is decided here and nowhere
// else. ctx's deadline is never put on the socket: the socket's timer and
// the context's could fire in either order, and the answer must not depend
// on which. If ctx has already ended, f does not run.
//
// A Step that times out interrupts c as well: a protocol step that stopped
// in the middle leaves the connection in an unknown state, possibly half
// way through a frame, so no later Step may trust it. Timed out is f
// returning os.ErrDeadlineExceeded, or f returning any error at all once d
// has passed, however f wrapped or flattened it (a %v takes the sentinel
// out of the chain, and the step still ran out of time). Otherwise Step
// clears the deadline and returns f's error. One Step at a time per connection (another is
// ErrStepBusy), never nested. A Step must end before another goroutine
// starts using c.
func (c *Conn) Step(ctx context.Context, d time.Duration, f func() error) error {
	s := c.s
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.intr.Load() {
		return ErrInterrupted
	}
	if !s.stepping.CompareAndSwap(false, true) {
		return ErrStepBusy
	}
	defer s.stepping.Store(false)
	yield(s, "step:begun")

	start := time.Now()
	// A connection that takes no deadline (a layer that has none) is still
	// bounded: d then runs as a timer that interrupts it, as the context does.
	var stop func() bool
	var timer stopper
	if d > 0 {
		if err := c.SetDeadline(start.Add(d)); err != nil {
			timer = startTimer(s, d, c.Interrupt)
		}
	}
	if ctx.Done() != nil { // a context that cannot end costs nothing
		stop = context.AfterFunc(ctx, c.Interrupt)
	}
	err := f()
	yield(s, "step:f-returned")
	timedOut := timer != nil && !timer.Stop() // the timer ran: it is the deadline that a socket would have reported
	yield(s, "step:timer-stopped")
	stopped := stop != nil && stop()
	yield(s, "step:stop-called")
	if stop != nil && (!stopped || ctx.Err() != nil) {
		// (context.cancel closes Done before it runs the AfterFunc, so stop can
		// report true after ctx ended: ctx.Err is the other witness.)
		// ctx ended, so the connection is to be interrupted, however f ended.
		// The AfterFunc may not have run yet: interrupt here, so that a Read
		// right after Step returns cannot succeed.
		c.Interrupt()
		return ctx.Err()
	}
	if timedOut || err != nil && (errors.Is(err, os.ErrDeadlineExceeded) || d > 0 && time.Since(start) >= d) {
		c.Interrupt()
		if timedOut && !errors.Is(err, os.ErrDeadlineExceeded) {
			err = fmt.Errorf("own: step ran out of time (%v): %w", d, os.ErrDeadlineExceeded)
		}
		return err
	}
	if d > 0 && timer == nil {
		_ = c.SetDeadline(time.Time{})
	}
	return err
}

// stopper is the part of a timer that Step uses.
type stopper interface{ Stop() bool }
