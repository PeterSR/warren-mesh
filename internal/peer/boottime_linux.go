package peer

import (
	"time"

	"golang.org/x/sys/unix"
)

// silenceClock counts time the machine was suspended too, which the monotonic
// clock does not: after a resume the far node's retransmitted FIN would else
// look like a close that came with no silence.
func silenceClock() time.Duration {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_BOOTTIME, &ts); err != nil {
		panic(err) // cannot fail on a supported kernel, and wall time must not be mixed in
	}
	return time.Duration(ts.Nano())
}
