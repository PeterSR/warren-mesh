//go:build owntest

package own

import (
	"context"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/conntest"
	"github.com/warren-mesh/warren-mesh/internal/testwait"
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
	schedulers.Store(ca.s, hook)
	schedulers.Store(cb.s, hook)
	t.Cleanup(func() { schedulers.Delete(ca.s); schedulers.Delete(cb.s) })
	if _, err := farA.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	type verdict struct {
		got []byte
		err error
	}
	judged := make(chan verdict, 1)
	go func() {
		defer close(release)                                         // whatever the verdict, the parked interrupts go on
		_ = farB.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends with the connection
		buf := make([]byte, 16)
		n, err := farB.Read(buf) // once: data in the mutant, the end in the fix
		judged <- verdict{buf[:n], err}
	}()
	ab, ba := Pipe(ctx, ca, cb)
	v := <-judged
	if len(v.got) != 0 {
		t.Fatalf("the far side was sent %q before any interrupt but the caller's", v.got)
	}
	if ab != 0 || ba != 0 {
		t.Fatalf("Pipe copied %d and %d bytes with an ended context", ab, ba)
	}
}
