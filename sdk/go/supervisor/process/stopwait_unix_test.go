//go:build unix

package process

import (
	"math"
	"testing"
	"time"
)

// The stop timeout saturates: a huge grace must not overflow into a
// negative timeout that fails every stop at once.
func TestStopWaitSaturates(t *testing.T) {
	for _, c := range []struct{ grace, want time.Duration }{
		{0, 5 * time.Second},
		{20 * time.Second, 25 * time.Second},
		{math.MaxInt64 - time.Second, math.MaxInt64},
		{math.MaxInt64, math.MaxInt64},
	} {
		if got := stopWait(c.grace); got != c.want {
			t.Errorf("stopWait(%v) = %v, want %v", c.grace, got, c.want)
		}
	}
}
