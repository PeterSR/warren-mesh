// Package wgrun is one run of the WireGuard link plugin (wg-link design 5.13):
// it waits for membership, builds the device and the stack, watches the store
// for adverts, plans, applies, reports routes and publishes this node's own
// advert. The decisions are pure (view.go, decide.go, clock.go's Alarm and
// the manager and plan packages); the run loop is a thin shell driven by
// channels and one timer, over a Clock it is given.
package wgrun

import (
	"time"
)

// Timer is a stoppable one-shot timer.
type Timer interface {
	C() <-chan time.Time
	Stop() bool
}

// Clock is the time the run reads: now, and timers.
type Clock interface {
	Now() time.Time
	NewTimer(d time.Duration) Timer
}

// RealClock is the system clock.
type RealClock struct{}

// Now is time.Now.
func (RealClock) Now() time.Time { return time.Now() }

// NewTimer is time.NewTimer.
func (RealClock) NewTimer(d time.Duration) Timer { return realTimer{time.NewTimer(d)} }

type realTimer struct{ t *time.Timer }

func (r realTimer) C() <-chan time.Time { return r.t.C }
func (r realTimer) Stop() bool          { return r.t.Stop() }

// Alarm is one timer that is set to a time and read from a channel. Setting
// it again replaces the earlier time; a zero time disarms it.
type Alarm struct {
	clock Clock
	t     Timer
	c     <-chan time.Time
}

// NewAlarm returns a disarmed alarm.
func NewAlarm(c Clock) *Alarm { return &Alarm{clock: c} }

// Set arms the alarm for at (a past time fires at once).
func (a *Alarm) Set(at time.Time) {
	a.Stop()
	if at.IsZero() {
		return
	}
	a.t = a.clock.NewTimer(max(0, at.Sub(a.clock.Now())))
	a.c = a.t.C()
}

// Stop disarms the alarm.
func (a *Alarm) Stop() {
	if a.t != nil {
		a.t.Stop()
	}
	a.t, a.c = nil, nil
}

// C fires when the time is reached. It blocks forever while disarmed.
func (a *Alarm) C() <-chan time.Time { return a.c }

// Earliest is the earliest non-zero time of ts, or zero.
func Earliest(ts ...time.Time) time.Time {
	var out time.Time
	for _, t := range ts {
		if !t.IsZero() && (out.IsZero() || t.Before(out)) {
			out = t
		}
	}
	return out
}

// Backoff doubles from Min to Max.
type Backoff struct {
	Min, Max time.Duration
	cur      time.Duration
}

// Next is the wait now; the one after is doubled, up to Max.
func (b *Backoff) Next() time.Duration {
	if b.cur == 0 {
		b.cur = b.Min
	}
	d := b.cur
	b.cur = min(b.cur*2, b.Max)
	return d
}

// Reset starts again from Min.
func (b *Backoff) Reset() { b.cur = 0 }

// Sleep waits d on clock, or until done is closed. It reports whether d passed.
func Sleep(c Clock, d time.Duration, done <-chan struct{}) bool {
	t := c.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C():
		return true
	case <-done:
		return false
	}
}
