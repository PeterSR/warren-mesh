// Package joined starts goroutines and serves requests that a WaitGroup
// counts, so that once a Wait returns no frame of the caller's package is
// left on any of them.
//
// A goroutine that ends with a deferred wg.Done is still on its stack for a
// moment after the Wait it released has returned: it is unwinding past the
// Done. When that deferred Done sits in the caller's own closure, the frame
// is the caller's, and nothing outside the goroutine can tell that frame
// from one that is still working. Here the whole goroutine body, and with it
// the Done, is this package's: the frames below f (or h) are this package's
// and the standard library's, which the callers' leak checks do not scan.
// So a frame of the caller on a goroutine after Wait is work, unless f
// panicked or called runtime.Goexit: a deferred Done then runs while all of
// the goroutine's frames are still on its stack, and that is outside the
// guarantee (it is a bug being flagged, and net/http recovers a handler
// panic only after the Done).
//
// The guarantee rests on the frame names. A closure of an inlined function
// is compiled as a closure of the function it was inlined into, and is then
// named after the caller's package. So nothing here may be inlined into a
// caller: the functions that make a goroutine are marked go:noinline, and
// the request handler is a named type, whose method keeps its own name where
// the constructor is inlined. The structural test (frames below f, from
// outside the package) keeps both true.
//
// The package takes the Done on itself rather than using sync.WaitGroup.Go,
// which would also keep the frame out of the callers' package, because
// SetAfterDone needs a frame of its own after the Done.
package joined

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// stall is how long every goroutine and request lingers after its Done, set
// by SetAfterDone, in nanoseconds.
var stall atomic.Int64

// SetAfterDone makes every goroutine and request of this package sleep for d
// right after its Done (or close), on its own stack, before it ends. It is
// for tests of the callers' leak checks: it widens the few instructions
// between the Done and the goroutine's end into a window a test lands in
// every time, and a check that is exact passes with it. The sleep is here,
// not a function the test passes, because a frame of the test's package would
// be one of the frames the check scans. It returns the function that removes
// the previous stall, so calls nest as long as they are undone in reverse
// order. Not for production code.
func SetAfterDone(d time.Duration) (restore func()) {
	prev := stall.Swap(int64(d))
	return func() { stall.Store(prev) }
}

func hook() {
	if d := stall.Load(); d > 0 {
		time.Sleep(time.Duration(d))
	}
}

// Go runs f in a goroutine and calls wg.Done when f returns. The caller has
// already called wg.Add(1).
//
//go:noinline
func Go(wg *sync.WaitGroup, f func()) {
	go func() {
		defer hook()
		defer wg.Done()
		f()
	}()
}

// AfterFunc is context.AfterFunc whose finish function also waits for f: it
// stops f from starting if ctx has not ended, and if f has started, returns
// after f has returned and the goroutine has done its last act in this
// package. It is safe to call more than once: later calls return when the
// first has.
//
//go:noinline
func AfterFunc(ctx context.Context, f func()) (finish func()) {
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { // own:ok runs the caller's f, which the caller says is not about a connection it owns
		defer hook()
		defer close(done)
		f()
	})
	return sync.OnceFunc(func() {
		if !stop() {
			<-done
		}
	})
}

// Handler serves h for each request enter lets in, and counts the request
// until h returns: enter calls wg.Add(1) and reports true, or refuses, and
// then the request is answered by refuse, on the server's goroutine, holding
// no count. It is a named type, not a closure, so the frame that holds the
// Done is always named joined.handler.ServeHTTP.
func Handler(wg *sync.WaitGroup, enter func() bool, h, refuse http.Handler) http.Handler {
	return handler{wg: wg, enter: enter, h: h, refuse: refuse}
}

type handler struct {
	wg        *sync.WaitGroup
	enter     func() bool
	h, refuse http.Handler
}

func (c handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !c.enter() {
		c.refuse.ServeHTTP(w, r)
		return
	}
	defer hook()
	defer c.wg.Done()
	c.h.ServeHTTP(w, r)
}
