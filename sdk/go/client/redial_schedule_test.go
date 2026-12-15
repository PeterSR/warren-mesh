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
	// A new Redial starts outside the fast phase.
	if _, wait := redialWait(redialFastTries, 0, false); wait != 200*time.Millisecond {
		t.Fatalf("first failure of a new Redial: wait %v, want 200ms", wait)
	}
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

// After a presence that held (Warren stopped) the renewals are 100 ms apart
// for 20 failures, then grow to a second; one that ended at once grows from
// 100 ms; one that was replaced waits a second, so two loops cannot replace
// each other many times a second. The schedule is pure, so no clock is needed.
func TestPresentWait(t *testing.T) {
	const fast, slow = 100 * time.Millisecond, time.Second
	fails, wait := presentWait(presentFastTries, slow, true, false, false)
	if fails != 0 || wait != fast {
		t.Fatalf("after a presence that held: %d, %v", fails, wait)
	}
	for i := 0; i < presentFastTries; i++ {
		if fails, wait = presentWait(fails, wait, false, false, true); wait != fast {
			t.Fatalf("failure %d after a held presence: %v, want %v", i+1, wait, fast)
		}
	}
	for _, want := range []time.Duration{2 * fast, 4 * fast, 8 * fast, slow, slow} {
		if fails, wait = presentWait(fails, wait, false, false, true); wait != want {
			t.Fatalf("slow phase: %v, want %v", wait, want)
		}
	}
	// Ended at once: no fast phase, grows from 100 ms.
	fails, wait = presentWait(0, fast, false, false, false)
	if fails != presentFastTries || wait != 2*fast {
		t.Fatalf("ended at once: %d, %v", fails, wait)
	}
	if _, wait = presentWait(0, fast, true, true, false); wait != slow {
		t.Fatalf("replaced: %v, want %v", wait, slow)
	}
	// A new Present with no history grows from 100 ms.
	fails, wait = presentFastTries, 0
	for _, want := range []time.Duration{fast, 2 * fast, 4 * fast} {
		if fails, wait = presentWait(fails, wait, false, false, true); wait != want {
			t.Fatalf("first failures: %v, want %v", wait, want)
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
