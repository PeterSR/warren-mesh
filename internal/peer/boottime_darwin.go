package peer

import (
	"time"

	"golang.org/x/sys/unix"
)

// silenceClock is CLOCK_MONOTONIC, which on macOS counts through sleep and is
// not stepped by NTP.
func silenceClock() time.Duration {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts); err != nil {
		panic(err) // cannot fail, and another clock must not be mixed in
	}
	return time.Duration(ts.Nano())
}
