package client

import "time"

// SetUnendorsedWait sets the least wait between unendorsed tries and returns
// a function that restores it.
func SetUnendorsedWait(d time.Duration) func() {
	old := unendorsedWait
	unendorsedWait = d
	return func() { unendorsedWait = old }
}

// RecordRedialWaits makes Redial's waits instant and sends each wait it
// picks to rec. The returned function restores the real timer.
func RecordRedialWaits(rec func(time.Duration)) func() {
	old := after
	after = func(d time.Duration) <-chan time.Time {
		rec(d)
		ch := make(chan time.Time, 1)
		ch <- time.Time{}
		return ch
	}
	return func() { after = old }
}
