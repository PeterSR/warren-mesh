package link

import (
	"testing"
	"time"
)

// The first 20 reconnects wait back unchanged, whatever it is, then it
// doubles up to the cap.
func TestLinkWait(t *testing.T) {
	for _, lo := range []time.Duration{100 * time.Millisecond, 5 * time.Second} {
		fails, back := 0, lo
		for i := 0; i < 20; i++ {
			var wait time.Duration
			fails, back, wait = linkWait(fails, back, 30*time.Second)
			if wait != lo {
				t.Fatalf("lo %v, try %d: wait %v", lo, i+1, wait)
			}
		}
		want := lo
		for want < 30*time.Second {
			var wait time.Duration
			fails, back, wait = linkWait(fails, back, 30*time.Second)
			want = min(want*2, 30*time.Second)
			if wait != want {
				t.Fatalf("lo %v: wait %v, want %v", lo, wait, want)
			}
		}
	}
}

func TestSpread(t *testing.T) {
	for i := 0; i < 200; i++ {
		if d := spread(time.Second); d < 700*time.Millisecond || d > 1300*time.Millisecond {
			t.Fatalf("spread(1s) = %v", d)
		}
	}
}
