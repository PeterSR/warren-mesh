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
		return time.Duration(time.Now().Round(0).UnixNano())
	}
	return time.Duration(ts.Nano())
}
