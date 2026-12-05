package daemon

import (
	"testing"
	"time"
)

// A program that started 200ms ago has run for 200ms whatever second it
// started in. The status used to carry whole seconds, so a program that
// crashes at once and happened to start late in a second looked to have
// run for nearly a second more than it had, and a 1s health window passed.
func TestProgramRanForKeepsTheFractionOfASecond(t *testing.T) {
	for _, ms := range []int{0, 1, 500, 900, 999} {
		start := time.Date(2026, 12, 5, 23, 12, 5, ms*int(time.Millisecond), time.UTC)
		now := start.Add(200 * time.Millisecond)
		p := ProgramStatus{State: "running", Since: formatSince(start)}
		ran, ok := p.ranFor(now)
		if !ok || ran != 200*time.Millisecond {
			t.Fatalf("started at .%03ds: ran %v (%v), want 200ms", ms, ran, ok)
		}
	}
	if _, ok := (ProgramStatus{State: "running"}).ranFor(time.Now()); ok {
		t.Fatal("a status without a start counted as having run")
	}
}
