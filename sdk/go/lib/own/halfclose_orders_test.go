//go:build owntest && (linux || darwin)

package own

import (
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// CloseWrite, Interrupt and Close racing on a loopback TCP pair, in every
// order of their steps (each yield point is a step boundary), on a pair with
// unsent data queued and on one whose data was all acknowledged (so that both
// branches of sendQueueEmpty run). The contract: a CloseWrite that succeeded,
// and a graceful Close, lose none of what was written before them; data the far
// side had acknowledged is never lost; an Interrupt or Close wakes the
// readers and the writers; when nothing was promised the far side sees the
// reset and never the FIN of a goodbye first (its TCP state is sampled after
// every step, so a FIN that was later followed by a reset still shows).
//
// What this does not cover, and why:
//   - The blocked reader and writer goroutines are not actors: they only wait
//     to be woken, and what they observe (ErrInterrupted, the bytes accepted)
//     does not depend on the order of the three racing calls.
//   - There is no neverBlocks socket, no Unix socket and no TLS layer here.
//     The first two take the same locked body with another branch of shutdown
//     (tests in abort_unix_test). A TLS CloseWrite takes the write deadline
//     over in several steps (its own 5 s one, then one in the past) and waits
//     for a writer; that is not modelled, because an Interrupt no longer
//     depends on the deadline at all: it resets the socket at once whatever
//     the CloseWrite is doing, and the only thing CloseWrite adds is its final
//     locked section, which is modelled. TestInterruptRacingATLSCloseWrite
//     runs a real tls.Conn instead.
//   - Kernel state is an input: after a half close the kernel counts the FIN
//     as unacknowledged until the far side's (delayed) ACK comes, so which
//     branch of sendQueueEmpty a drained pair takes would depend on timing. The
//     drained variant therefore forces "empty" through a seam of the owntest
//     build, and the queued one has data that stays queued: both branches run,
//     in every order. (On darwin the production rule also wants the FIN
//     acknowledged, FIN_WAIT_2, which the seam does not wait for: the seam
//     models the branch, not the kernel.)
//
// Expected, from the order alone: the first of the Interrupt, second
// Interrupt and Close bodies decides. A Close first is graceful. An Interrupt
// first aborts at once (the far side sees the reset and no goodbye), except
// that after a CloseWrite which returned nil it resets only when the send
// queue is empty. A CloseWrite returns nil exactly when its final locked
// section ran before every one of those bodies.
func TestHalfCloseInterruptAndCloseUnderEveryOrder(t *testing.T) {
	var total atomic.Int64
	// W is CloseWrite, I an Interrupt, J a second Interrupt, C a Close, and
	// ! a CloseWrite whose half close fails (a TLS close_notify that cannot be
	// written). An error from the shutdown itself is not modelled: it needs a
	// descriptor that is gone, which only Close takes away, and Close is an
	// actor here.
	for _, queued := range []bool{true, false} {
		for _, sc := range []string{"W", "I", "C", "WI", "WC", "IC", "WIC", "IJ", "WIJ", "W!", "W!I", "W!IC"} {
			cfg := tcpCfg{queued: queued, W: strings.Contains(sc, "W"), I: strings.Contains(sc, "I"),
				J: strings.Contains(sc, "J"), C: strings.Contains(sc, "C"), failCW: strings.Contains(sc, "!")}
			t.Run(fmt.Sprintf("queued=%v/%s", queued, sc), func(t *testing.T) {
				n, ok := explore(t, func(pick picker) bool { return cfg.trial(t, pick) })
				total.Add(int64(n))
				if !ok {
					t.FailNow()
				}
			})
		}
	}
	t.Cleanup(func() { t.Logf("CloseWrite, Interrupt and Close on TCP: %d orders explored", total.Load()) })
}

type tcpCfg struct{ queued, W, I, J, C, failCW bool }

// failCW is a connection whose half close fails without doing anything.
type failCW struct{ *net.TCPConn }

func (failCW) CloseWrite() error { return errors.New("close_notify could not be written") }

// within receives from ch, or says that nothing came in time.
func within[T any](ch <-chan T) (T, bool) {
	timer := time.NewTimer(testwait.Timeout()) // testwait:ok the bound itself: it is what turns a hang into a failure
	defer timer.Stop()
	select {
	case v := <-ch:
		return v, true
	case <-timer.C:
		var zero T
		return zero, false
	}
}

func (cfg tcpCfg) trial(t *testing.T, pick picker) bool {
	queued, W, I, J, C := cfg.queued, cfg.W, cfg.I, cfg.J, cfg.C
	a, far := tcpPair(t)
	// The trial is over when it returns: the far side's close then resets, so
	// that no TIME_WAIT is left behind (a suite of thousands of trials would
	// run a small ephemeral port range dry).
	defer func() { _ = far.(*net.TCPConn).SetLinger(0); far.Close() }()
	// Small buffers keep the queued data small (and the run short).
	if kernelQueue {
		_ = a.(*net.TCPConn).SetWriteBuffer(32 << 10)
		_ = far.(*net.TCPConn).SetReadBuffer(32 << 10)
	}
	a0 := a
	var c *Conn
	if cfg.failCW {
		c = Wrap(failCW{a.(*net.TCPConn)})
	} else {
		c = Wrap(a)
	}
	defer c.Close()
	// What was written before the orders: queued, filled until the kernel
	// takes no more; or a few bytes that the far side has acknowledged but not read.
	var written int
	if queued {
		written += fillQueue(t, c) // until the kernel takes no more and the far side's window is shut
	} else {
		if _, err := c.Write(make([]byte, 100)); err != nil {
			t.Fatal(err)
		}
		written = 100
		testwait.For(t, "the data to be acknowledged", func() bool { return acked(c) })
	}
	reader := make(chan error, 1)
	go func() { _, err := c.Read(make([]byte, 1)); reader <- err }()
	type wr struct {
		n   int
		err error
	}
	writer := make(chan wr, 1)
	// A writer blocked on the full queue, where the kernel keeps one (macOS
	// takes the data into the far side's buffer, and the writer would finish).
	hasWriter := queued && kernelQueue
	if hasWriter {
		go func() { n, err := c.Write(zeros64k); writer <- wr{n, err} }()
	}

	sch := newSched(nil)
	schedulers.Store(c.s, sch.hook)
	var werr error
	if W {
		sch.add("W", func() { werr = c.CloseWrite() }, nil)
	}
	if I {
		sch.add("I", c.Interrupt, nil)
	}
	if J {
		sch.add("J", c.Interrupt, nil)
	}
	if C {
		sch.add("C", func() { _ = c.Close() }, nil)
	}
	if !queued || !kernelQueue {
		// The drained pair says that its send queue is empty, whatever the
		// kernel has to say about the FIN that a half close sent. Where the
		// kernel cannot keep data queued on loopback (macOS), the queued pair
		// says that it is not empty, for the same branch to run.
		queueOverrides.Store(c.s, !queued)
		defer queueOverrides.Delete(c.s)
	}
	var farStates, nearStates []int
	sch.afterStep = func(a *actor) {
		farStates = append(farStates, tcpState(t, far))
		nearStates = append(nearStates, tcpState(t, a0))
	}
	sch.run(pick)
	schedulers.Delete(c.s)

	fail := func(format string, args ...any) bool {
		t.Errorf(format+"\norder: %s", append(args, sch.order())...)
		return false
	}
	// body is the position in the order of the step that ran a locked body.
	body := func(step string) int {
		if i := sch.idx(step); i >= 0 {
			return i
		}
		return 1 << 30
	}
	iBody, cBody := min(body("I@interrupt:before"), body("J@interrupt:before")), body("C@close:before")
	wFinal := body("W@closewrite:after-call")
	// CloseWrite returns nil exactly when it got through its final locked
	// section before an Interrupt or a Close took the lock.
	if wantNil := W && !cfg.failCW && wFinal < min(iBody, cBody); (werr == nil) != wantNil && W {
		return fail("CloseWrite = %v, but it returns nil only when no Interrupt or Close came before it finished (want nil: %v)", werr, wantNil)
	}
	wOK := W && werr == nil
	aborted := iBody < cBody
	// A socket whose CloseWrite returned nil is reset only on an empty queue.
	expectReset := aborted && !(wOK && queued)
	woke := I || C
	if woke {
		err, ok := within(reader)
		if !ok {
			return fail("the interrupt did not wake the reader")
		}
		if !errors.Is(err, ErrInterrupted) {
			return fail("the reader ended with %v", err)
		}
		reader = nil
	}
	var w wr
	gotW := false
	if hasWriter && (woke || wOK) {
		var ok bool
		if w, ok = within(writer); !ok {
			return fail("the writer was not woken")
		}
		gotW = true
	}
	_ = c.Close()
	if hasWriter && !gotW {
		var ok bool
		if w, ok = within(writer); !ok {
			return fail("the writer outlived Close")
		}
	}
	written += w.n
	if reader != nil {
		if _, ok := within(reader); !ok {
			return fail("the reader outlived Close")
		}
	}
	if expectReset {
		// With no half close in play no FIN may have gone out before it (the far
		// side could not show it yet with data queued, so the sender's own state is
		// looked at too). A CloseWrite that reached the socket may have sent one.
		if !W || cfg.failCW {
			for i, st := range nearStates {
				if st == tcpFinWait1 || st == tcpFinWait2 {
					return fail("nothing was promised, but a FIN was sent (sender state sampled after step %d: %v)", i, nearStates)
				}
			}
			for i, st := range farStates {
				if st == tcpCloseWait {
					return fail("nothing was promised, but the far side was shown the FIN of a goodbye (state sampled after step %d: %v)", i, farStates)
				}
			}
		}
		if queued && !kernelQueue {
			// With the far side's window shut, as it is when the data stays
			// unread, an RST that arrives behind the probe bytes of the stalled
			// sender is not accepted, so macOS does not show the far side a
			// reset there. The sender's own socket is what is left to check.
			for _, st := range nearStates {
				if st == tcpClose || st == -1 {
					return true
				}
			}
			return fail("an Interrupt came first, but the sender's socket never reached CLOSED (%v)", nearStates)
		}
	}
	_ = far.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends with the connection
	// Only how much arrived matters, so it is counted, not kept: a suite of
	// thousands of trials would otherwise allocate gigabytes of garbage.
	gotN, err := io.Copy(io.Discard, far)
	// Delivered: everything that was acknowledged, and everything of a
	// connection that was not reset.
	promised := !queued || !expectReset
	if promised && int(gotN) != written {
		return fail("the far side read %d of %d bytes (%v); CloseWrite = %v", int(gotN), written, err, werr)
	}
	if !promised && int(gotN) > written {
		return fail("the far side read more than was written")
	}
	if !expectReset {
		// Graceful: the stream ended with the FIN, and nothing reset it.
		if err != nil {
			return fail("the far side read %d bytes and then %v; CloseWrite = %v", int(gotN), err, werr)
		}
		if st := tcpState(t, far); st != tcpCloseWait {
			return fail("the connection was not reset, but the far side is in state %d, not CLOSE_WAIT; CloseWrite = %v", st, werr)
		}
		return true
	}
	// An abort that follows the shutdown of the write side by an instant:
	// macOS has shown the FIN and no reset to the far side then.
	finSent := W && !cfg.failCW && body("W@closewrite:before") < iBody
	if finSent && !resetsAfterFIN {
		return true
	}
	if st := tcpState(t, far); st != tcpClose {
		return fail("an Interrupt came first, but the far side was not reset (state %d, read %d of %d bytes, %v); CloseWrite = %v", st, int(gotN), written, err, werr)
	}
	return true
}
