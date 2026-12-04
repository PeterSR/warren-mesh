// Package hlc is a hybrid logical clock: a timestamp that stays close to wall
// time, never goes backwards, and orders events correctly even when one
// machine's clock is wrong. Warren stamps every object it signs with one.
//
// A Time is wall nanoseconds plus a counter for events in the same
// nanosecond. Its text form is a fixed 20-digit and 5-digit decimal string
// joined by "/", so text order is time order.
package hlc

import (
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"
)

// Time is one hybrid logical clock reading.
type Time struct {
	Wall    int64  // unix nanoseconds
	Counter uint16 // orders events within the same Wall
}

// Before reports whether t orders before u.
func (t Time) Before(u Time) bool {
	return t.Wall < u.Wall || (t.Wall == u.Wall && t.Counter < u.Counter)
}

// Compare returns -1, 0 or 1 as t is before, equal to or after u.
func (t Time) Compare(u Time) int {
	switch {
	case t.Before(u):
		return -1
	case u.Before(t):
		return 1
	}
	return 0
}

// IsZero reports whether t is the zero Time.
func (t Time) IsZero() bool { return t.Wall == 0 && t.Counter == 0 }

// String is the fixed-width text form, e.g. "01764582011123456789/00003".
func (t Time) String() string { return fmt.Sprintf("%020d/%05d", t.Wall, t.Counter) }

// MarshalText implements encoding.TextMarshaler.
func (t Time) MarshalText() ([]byte, error) { return []byte(t.String()), nil }

// UnmarshalText implements encoding.TextUnmarshaler; it accepts only the
// fixed-width form.
func (t *Time) UnmarshalText(b []byte) error {
	p, err := Parse(string(b))
	if err != nil {
		return err
	}
	*t = p
	return nil
}

var errFormat = errors.New("hlc: want 20 digits, '/', 5 digits")

// Parse reads the fixed-width text form.
func Parse(s string) (Time, error) {
	if len(s) != 26 || s[20] != '/' {
		return Time{}, errFormat
	}
	// Digits only: ParseInt would also accept a leading sign.
	for i := 0; i < len(s); i++ {
		if i != 20 && (s[i] < '0' || s[i] > '9') {
			return Time{}, errFormat
		}
	}
	w, err := strconv.ParseInt(s[:20], 10, 64)
	if err != nil || w < 0 {
		return Time{}, errFormat
	}
	c, err := strconv.ParseUint(s[21:], 10, 16)
	if err != nil {
		return Time{}, errFormat
	}
	return Time{Wall: w, Counter: uint16(c)}, nil
}

// Clock issues readings. The zero value is not usable; use New.
type Clock struct {
	mu   sync.Mutex
	now  func() time.Time
	last Time
}

// New returns a clock reading wall time from now (time.Now when nil).
func New(now func() time.Time) *Clock {
	if now == nil {
		now = time.Now
	}
	return &Clock{now: now}
}

// Now returns a reading later than every reading this clock has issued or
// observed.
func (c *Clock) Now() Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	w := c.now().UnixNano()
	if w > c.last.Wall {
		c.last = Time{Wall: w}
		return c.last
	}
	if c.last.Counter == ^uint16(0) {
		// Move on to the next nanosecond rather than fail: the clock stays
		// monotonic and close to wall time.
		c.last = Time{Wall: c.last.Wall + 1}
		return c.last
	}
	c.last.Counter++
	return c.last
}

// Observe merges a reading received from elsewhere, so later readings of this
// clock order after it. The caller decides whether a reading is plausible
// (see TooFarAhead) before observing it.
func (c *Clock) Observe(t Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.last.Before(t) {
		c.last = t
	}
}

// Floor sets the clock to at least t, e.g. after restoring a database
// snapshot whose newest object was stamped t.
func (c *Clock) Floor(t Time) { c.Observe(t) }

// Last is the latest reading issued or observed.
func (c *Clock) Last() Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.last
}

// TooFarAhead reports whether t is more than slack ahead of local wall time.
// Such readings are parked, not observed, so one node with a clock in the
// future cannot drag every other node's clock forward. A peer's measured clock
// offset never widens the window: a relayed object's author is not the relay,
// and a lying peer could report any offset.
func TooFarAhead(t Time, local time.Time, slack time.Duration) bool {
	return t.Wall > local.Add(slack).UnixNano()
}
