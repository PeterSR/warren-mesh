package own

import (
	"context"
	"io"
	"sync"
)

// Pipe copies between a and b both ways until both directions end, and
// owns both: it closes them before it returns. A direction that ends
// cleanly becomes a half close of the other side. A direction that ends with
// an error, a half close the other side cannot take, or an interrupt of
// either end aborts both: Pipe interrupts a and b, so the other copy wakes.
// An end that an interrupt cannot wake (neither a socket nor a connection
// that takes deadlines) is closed by the abort itself, as any abort of an
// owner that ends the connection for good must, so no copy waits for that
// end's own peer; the far side of such an end sees it closed, not aborted,
// and may take that for a clean end. Cancelling ctx aborts both, as an
// error does; a ctx that has ended at entry copies nothing: both ends are
// interrupted and closed and Pipe returns at once, whatever the ends are.
// What a direction that ended cleanly delivered survives that abort only if
// the far side does not send on: data that arrives after the abort on a half
// closed socket with a queue makes the kernel reset it (see Conn.CloseWrite
// and Conn.Interrupt). It copies between the views, so io.Copy still sees
// *net.TCPConn and *net.UnixConn and, on Linux, splices between two TCP or
// unix stream sockets, one of them TCP. It returns the bytes copied each way.
//
// Pipe panics if either handle was moved with Keep: a moved handle is not
// an owner, and Pipe's closes would be refused or, worse, free what its
// new owner holds.
func Pipe(ctx context.Context, a, b *Conn) (ab, ba int64) {
	if a.moved.Load() || b.moved.Load() {
		panic("own: Pipe of a connection that was moved to another owner")
	}
	if ctx.Err() != nil {
		// Ended before the copies start: abort and free both ends here, on
		// the caller's goroutine, and copy nothing. Interrupting alone would
		// leave an end that cannot be woken (neither a socket nor a deadline
		// taker) to forward whatever was read ahead, and Pipe would not
		// return until the far side did. The far side of a socket sees an
		// abort; the far side of an end that cannot be woken sees a plain
		// close, which it may take for a clean end.
		a.Interrupt()
		b.Interrupt()
		_ = a.Close()
		_ = b.Close()
		return 0, 0
	}
	if ctx.Done() != nil {
		// Interrupt only. A close here would run an end's hooks on the
		// callback's own goroutine, which Pipe does not wait for; the watcher
		// below, which Pipe does wait for, always runs once any interrupt
		// closes Done, and it alone holds the close fallback for an end that
		// cannot be woken.
		stop := context.AfterFunc(ctx, func() { a.Interrupt(); b.Interrupt() })
		defer stop()
	}
	// An end that is interrupted or closed while a copy is blocked reading
	// the other end (a half closed stream whose service is silent) aborts
	// both, so that copy wakes too. The watcher ends with the copies. It is
	// the only closer of an end that cannot be woken: everything else in Pipe
	// interrupts, and an interrupt from outside Pipe reaches only this.
	finished := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		select {
		case <-a.Done():
		case <-b.Done():
		case <-finished:
			return
		}
		a.abort()
		b.abort()
	}()
	var copies sync.WaitGroup
	copies.Add(2)
	go func() { defer copies.Done(); ab = pipeOne(b, a, a, b) }()
	go func() { defer copies.Done(); ba = pipeOne(a, b, a, b) }()
	copies.Wait()
	close(finished)
	wg.Wait()
	_ = a.Close()
	_ = b.Close()
	return ab, ba
}

// pipeOne copies src to dst and says what it did: interrupt both on a failure
// or an interrupt (the watcher in Pipe then closes what an interrupt cannot
// wake), a half close of dst on a clean end.
func pipeOne(dst, src, a, b *Conn) (n int64) {
	abort := func() { a.Interrupt(); b.Interrupt() }
	if p := src.s.pending; len(p) > 0 {
		src.s.pending = nil
		m, err := dst.s.view.Write(p)
		n += int64(m)
		if err != nil {
			abort()
			return n
		}
	}
	m, err := io.Copy(dst.s.view, src.s.view)
	n += m
	// An interrupted socket reads as a clean end, which this must not take
	// for the peer's goodbye. The flag is set before the shutdown that woke
	// the read, so it is seen here.
	if err != nil || src.s.intr.Load() || dst.s.intr.Load() {
		abort()
		return n
	}
	if err := dst.CloseWrite(); err != nil {
		abort()
	}
	return n
}
