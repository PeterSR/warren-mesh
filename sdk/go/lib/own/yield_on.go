//go:build owntest

package own

import (
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// The owntest build lets a test see and order the racing events of the
// primitives: a scheduler registered for a connection's state is called at
// every named yield point of that connection, and may block there. A
// connection without one (a caller's locked section in a later suite) is
// inert.
var (
	schedulers sync.Map // *state -> func(point string)
	timers     sync.Map // *state -> func(d time.Duration, f func()) stopper
)

// Hook, if set, is called at every yield point of every connection, with the
// address of the far end of the connection it is for, for a test in another
// package that has no handle on a connection's state (the SDK's, whose
// connection is made inside the call it tests). A test acts only for the
// address of the connection under test, so that a straggler from an earlier
// test, which has other addresses, cannot trigger it.
var Hook atomic.Pointer[func(point string, remote net.Addr)]

func yield(s *state, point string) {
	if h := Hook.Load(); h != nil {
		(*h)(point, s.raw.RemoteAddr())
	}
	if h, ok := schedulers.Load(s); ok {
		h.(func(string))(point)
	}
}

// assertLocked panics if mu is not held: a try that succeeds means that no one
// holds it (a holder is the caller, or another goroutine, in which case the
// check cannot tell and lets it pass; no suite parks an actor under the lock).
func assertLocked(mu *sync.Mutex) {
	if mu.TryLock() {
		mu.Unlock()
		panic("own: half close state used without state.mu")
	}
}

// queueOverrides maps a connection to what sendQueueEmpty must say about it:
// the kernel's answer after a half close depends on when the far side's
// acknowledgement of the FIN comes (a delayed ACK takes up to 40 ms on
// loopback), so a suite that means to run the branch decides it.
var queueOverrides sync.Map // *state -> bool

func queueOverride(s *state) (empty, ok bool) {
	v, ok := queueOverrides.Load(s)
	if !ok {
		return false, false
	}
	return v.(bool), true
}

func startTimer(s *state, d time.Duration, f func()) stopper {
	if h, ok := timers.Load(s); ok {
		return h.(func(time.Duration, func()) stopper)(d, f)
	}
	return time.AfterFunc(d, f)
}
