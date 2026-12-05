//go:build !owntest

package own

import (
	"sync"
	"time"
)

// yield is a named point where the owntest build hands control to a
// scheduler; here it is empty and the compiler removes it. Points sit only
// where no lock and no descriptor semaphore is held.
func yield(*state, string) {}

// assertLocked is the owntest build's check that a half close field is used
// under its lock; here it is empty.
func assertLocked(*sync.Mutex) {}

// queueOverride is the owntest build's seam to run both branches of
// sendQueueEmpty on purpose; here it says nothing.
func queueOverride(*state) (empty, ok bool) { return false, false }

// startTimer starts the timer a Step uses when its connection takes no
// deadline.
func startTimer(_ *state, d time.Duration, f func()) stopper { return time.AfterFunc(d, f) }
