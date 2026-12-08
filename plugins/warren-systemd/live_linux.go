package main

import (
	"context"
	"sync"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor/process"
)

// liveUnits remembers, per unit, the main process systemd named and Inspect
// found running, with a handle (a pidfd) on that process. A nil *liveUnits
// remembers nothing.
type liveUnits struct {
	mu    sync.Mutex
	units map[string]*liveUnit
}

// liveUnit is one remembered main process. mu guards h, which is nil once
// closed: a handle is never closed while another goroutine looks through it.
type liveUnit struct {
	mu    sync.Mutex
	h     *process.Handle
	since time.Time
}

func (e *liveUnit) close() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.h != nil {
		_ = e.h.Close()
		e.h = nil
	}
}

func newLiveUnits() *liveUnits { return &liveUnits{units: map[string]*liveUnit{}} }

// inspect observes the remembered main process of l's unit, and reports ok
// only when it is running and its handle shows it alive both before and
// after the observation: then the pid the observation read was that
// process, and still the unit's main pid. Anything else (no entry, an exit,
// an error, a mismatch) forgets the entry and leaves the answer to systemd.
func (lu *liveUnits) inspect(ctx context.Context, l supervisor.Launch) (supervisor.Process, bool) {
	if lu == nil {
		return supervisor.Process{}, false
	}
	lu.mu.Lock()
	e := lu.units[unit(l)]
	lu.mu.Unlock()
	if e == nil {
		return supervisor.Process{}, false
	}
	e.mu.Lock()
	if e.h != nil && !e.h.Exited() {
		p, err := process.Observe(ctx, l, e.h.PID(), nil)
		if err == nil && p.Running && !e.h.Exited() {
			p.Since = e.since
			e.mu.Unlock()
			return p, true
		}
	}
	e.mu.Unlock()
	lu.drop(unit(l), e)
	return supervisor.Process{}, false
}

// remember keeps pid as the main process of l's unit, which systemd named
// and an observation found running. The handle is opened after both, so it
// may refer to a process that took pid since: the next inspect observes it
// before trusting it, and a process that is not l's fails that observation.
func (lu *liveUnits) remember(l supervisor.Launch, pid int, since time.Time) {
	if lu == nil {
		return
	}
	h, err := process.OpenHandle(pid)
	if err != nil {
		return
	}
	lu.mu.Lock()
	old := lu.units[unit(l)]
	lu.units[unit(l)] = &liveUnit{h: h, since: since}
	// Units whose process has exited and that nobody inspects any more
	// (their launch ended without a Stop through this backend) are closed
	// here, so a long-running supervisor holds no stale fds. One that is
	// being looked at is left for its inspect to drop.
	var stale []*liveUnit
	for k, e := range lu.units {
		if k == unit(l) || !e.mu.TryLock() {
			continue
		}
		gone := e.h == nil || e.h.Exited()
		e.mu.Unlock()
		if gone {
			delete(lu.units, k)
			stale = append(stale, e)
		}
	}
	lu.mu.Unlock()
	if old != nil {
		old.close()
	}
	for _, e := range stale {
		e.close()
	}
}

// forget drops what is remembered of l's unit.
func (lu *liveUnits) forget(l supervisor.Launch) {
	if lu == nil {
		return
	}
	lu.mu.Lock()
	e := lu.units[unit(l)]
	delete(lu.units, unit(l))
	lu.mu.Unlock()
	if e != nil {
		e.close()
	}
}

// drop removes the entry for name if it is still e, and closes e.
func (lu *liveUnits) drop(name string, e *liveUnit) {
	lu.mu.Lock()
	if lu.units[name] == e {
		delete(lu.units, name)
	}
	lu.mu.Unlock()
	e.close()
}
