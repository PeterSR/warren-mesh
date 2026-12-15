package client

import "time"

// SetUnendorsedWait sets the least wait between unendorsed tries and returns
// a function that restores it.
func SetUnendorsedWait(d time.Duration) func() {
	old := unendorsedWait
	unendorsedWait = d
	return func() { unendorsedWait = old }
}
