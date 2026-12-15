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
