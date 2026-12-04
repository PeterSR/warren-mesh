package own

import (
	"sync"
	"sync/atomic"
)

// Lease is a release that must run exactly once: by its holder's deferred
// Drop, or by whoever it was moved to. A nil *Lease is an empty one.
type Lease struct{ f atomic.Pointer[func()] }

// Hold makes a lease of f (nil f: an empty lease).
func Hold(f func()) *Lease {
	l := &Lease{}
	if f != nil {
		l.f.Store(&f)
	}
	return l
}

// Drop runs f unless it already ran or was moved. For defer.
func (l *Lease) Drop() {
	if l == nil {
		return
	}
	if f := l.f.Swap(nil); f != nil {
		(*f)()
	}
}

// Move empties l and returns f guarded to run once, usually for c.OnClose.
// If l was empty, the result does nothing.
func (l *Lease) Move() func() {
	if l == nil {
		return func() {}
	}
	f := l.f.Swap(nil)
	if f == nil {
		return func() {}
	}
	return sync.OnceFunc(*f)
}
