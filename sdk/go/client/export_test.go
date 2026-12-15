package client

import "time"

// SetUnendorsedWait sets the least wait between unendorsed tries and returns
// a function that restores it.
func SetUnendorsedWait(d time.Duration) func() {
	old := unendorsedWait
	unendorsedWait = d
	return func() { unendorsedWait = old }
}

// RecordWaits makes the waits of Redial and Present instant and sends each wait it
// picks to rec. The returned function restores the real timer.
func RecordWaits(rec func(time.Duration)) func() {
	old := after
	after = func(d time.Duration) <-chan time.Time {
		rec(d)
		ch := make(chan time.Time, 1)
		ch <- time.Time{}
		return ch
	}
	return func() { after = old }
}

// PinJitterLow makes every jittered wait its lowest value (70%), so a floor
// applied before the jitter shows. The returned function restores it.
func PinJitterLow() func() {
	old := jitter
	jitter = func(d time.Duration) time.Duration { return d * 7 / 10 }
	return func() { jitter = old }
}

// SetClock makes now return the time clock returns, and restores it.
func SetClock(clock func() time.Time) func() {
	old := now
	now = clock
	return func() { now = old }
}
