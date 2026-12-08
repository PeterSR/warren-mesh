//go:build owntest

package own

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/conntest"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// With a context that ended before Pipe was called, no byte is copied: Pipe
// itself interrupts both ends before the copies start. The end to end test
// of that (TestPipeWithAnEndedContextMovesNothing) can be passed by chance
// without the entry interrupt, because the interrupt of the context's
// AfterFunc often gets there before the copies do. This one parks every
// interrupt that is not the caller's own until the far side has been
// judged, so only the entry interrupt can stop the copy in time.
func TestPipeEntryInterruptAloneStopsTheCopy(t *testing.T) {
	a, farA := conntest.SocketPair(t)
	b, farB := conntest.SocketPair(t)
	ca, cb := Wrap(a), Wrap(b)
	release := make(chan struct{})
	caller := gid()
	hook := func(point string) {
		if point == "interrupt:before" && gid() != caller {
			<-release
		}
	}
	t.Cleanup(func() { schedulers.Delete(ca.s); schedulers.Delete(cb.s) })
	// Pipe frees both ends on the caller's goroutine. The check below pins the
	// order of the explicit interrupts before the closes. At entry the one
	// observable difference is for an end that was half closed before Pipe: an
	// abort resets it, a graceful close does not. Each end must have been
	// aborted by the entry interrupt before its Close begins (the hook runs
	// ahead of the interrupt that Close does).
	var closedUnaborted atomic.Int32
	closeHook := func(c *Conn) func(string) {
		return func(point string) {
			if point == "close:before" && !c.s.intr.Load() {
				closedUnaborted.Add(1)
			}
			hook(point)
		}
	}
	schedulers.Store(ca.s, closeHook(ca))
	schedulers.Store(cb.s, closeHook(cb))
	if _, err := farA.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	if _, err := farB.Write([]byte("pong")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	// Two judges, one per direction. The parked interrupts go on once both
	// have a verdict, so each end can be stopped only by the caller's own.
	type verdict struct {
		got []byte
		err error
	}
	judged := make(chan verdict, 2)
	var judges sync.WaitGroup
	judge := func(far net.Conn) {
		defer judges.Done()
		_ = far.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends with the connection
		buf := make([]byte, 16)
		n, err := far.Read(buf) // once: data in the mutant, the end in the fix
		judged <- verdict{buf[:n], err}
	}
	judges.Add(2)
	go judge(farB)
	go judge(farA)
	go func() {
		judges.Wait()
		close(release) // whatever the verdicts, the parked interrupts go on
	}()
	ab, ba := Pipe(ctx, ca, cb)
	for i := 0; i < 2; i++ {
		if v := <-judged; len(v.got) != 0 {
			t.Fatalf("a far side was sent %q before any interrupt but the caller's", v.got)
		}
	}
	if ab != 0 || ba != 0 {
		t.Fatalf("Pipe copied %d and %d bytes with an ended context", ab, ba)
	}
	if n := closedUnaborted.Load(); n != 0 {
		t.Fatalf("%d ends were closed without the entry interrupt having aborted them", n)
	}
}
