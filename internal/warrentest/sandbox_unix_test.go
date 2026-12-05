//go:build linux || darwin

package warrentest

import "testing"

func TestNprocLimit(t *testing.T) {
	if got := nprocLimit(1000, 1<<40); got != 1000+nprocHeadroom {
		t.Errorf("count plus headroom: %d", got)
	}
	if got := nprocLimit(1000, 1100); got != 1100 {
		t.Errorf("not clamped to the hard limit: %d", got)
	}
}
