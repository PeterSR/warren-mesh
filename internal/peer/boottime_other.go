//go:build !linux && !darwin

package peer

import "time"

// silenceClock is wall time (Round(0) drops the monotonic reading, which
// stops during a suspend).
func silenceClock() time.Duration { return time.Duration(time.Now().Round(0).UnixNano()) }
