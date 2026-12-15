package client

import (
	"testing"
	"time"
)

// Redial's schedule is what a Warren restart costs a long-lived stream: the
// first dial after a stream that held is at once, the next ones come every
// 100 ms (Warren is back within about a second), and only a long run of
// failures backs off.
func TestRedialWait(t *testing.T) {
	fails, wait := redialWait(7, 3*time.Second, true)
	if fails != 0 || wait != 0 {
		t.Fatalf("after a stream that held: %d failures, wait %v", fails, wait)
	}
	for i := 0; i < 20; i++ {
		fails, wait = redialWait(fails, wait, false)
		if wait != 100*time.Millisecond {
			t.Fatalf("failure %d: wait %v, want 100ms", i+1, wait)
		}
	}
	want := 200 * time.Millisecond
	for want < 30*time.Second {
		fails, wait = redialWait(fails, wait, false)
		if wait != want {
			t.Fatalf("slow phase: wait %v, want %v", wait, want)
		}
		want *= 2
	}
	for i := 0; i < 3; i++ {
		_, wait = redialWait(fails, wait, false)
		if wait != 30*time.Second {
			t.Fatalf("wait %v, want the 30s cap", wait)
		}
	}
}

// A presence that Warren ended after it held (it stopped) is asked for again
// without the second's wait, and one that ended at once or was replaced by
// another Present of the instance is not, or two loops would replace each
// other many times a second. The schedule is pure, so no clock is needed.
func TestPresentWait(t *testing.T) {
	const fast, slow = 100 * time.Millisecond, time.Second
	if got := presentWait(slow, true, false); got != fast {
		t.Fatalf("after a presence that held: %v, want %v", got, fast)
	}
	if got := presentWait(fast, true, true); got != slow {
		t.Fatalf("after a replaced presence: %v, want %v", got, slow)
	}
	var wait time.Duration
	for _, want := range []time.Duration{fast, 2 * fast, 4 * fast, 8 * fast, slow, slow} {
		if wait = presentWait(wait, false, false); wait != want {
			t.Fatalf("failing: %v, want %v", wait, want)
		}
	}
}

// jitter stays within 30% of the wait, and is not a constant.
func TestJitter(t *testing.T) {
	seen := map[time.Duration]bool{}
	for i := 0; i < 200; i++ {
		d := jitter(100 * time.Millisecond)
		if d < 70*time.Millisecond || d > 130*time.Millisecond {
			t.Fatalf("jitter(100ms) = %v", d)
		}
		seen[d] = true
	}
	if len(seen) < 10 {
		t.Fatalf("only %d distinct values", len(seen))
	}
	if jitter(0) != 0 {
		t.Fatal("jitter(0) != 0")
	}
}
