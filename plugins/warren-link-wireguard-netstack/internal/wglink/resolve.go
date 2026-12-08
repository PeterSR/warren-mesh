package wglink

import (
	"context"
	"net/netip"
	"slices"
	"sort"
	"sync"
	"time"
)

// Resolver limits.
const (
	MaxAnswers  = 4
	MaxInFlight = 4
	MaxNames    = 256
	AnswerTTL   = 5 * time.Minute
	FailureTTL  = 30 * time.Second
	LookupTime  = 5 * time.Second
)

// Cache is the resolver's state, with no I/O and no clock: the caller passes
// the time of each call. It is not safe for concurrent use; Resolver wraps it.
type Cache struct {
	check    AddrCheck
	entries  map[string]*cacheEntry
	inflight map[string]bool
	tick     uint64
}

type cacheEntry struct {
	addrs   []netip.Addr
	expires time.Time
	used    uint64
}

// NewCache returns an empty cache whose answers pass check.
func NewCache(check AddrCheck) *Cache {
	return &Cache{check: check, entries: map[string]*cacheEntry{}, inflight: map[string]bool{}}
}

// Begin says which of names to look up now. names is every DNS name the
// current adverts mention (lower case); each one held is marked used, so the
// least recently used goes first when the cache is over MaxNames. A name is
// looked up when it has no entry or its entry is past its time, is not
// already in flight, and fewer than MaxInFlight lookups run; the answer is
// sorted by name and the names it returns are now in flight.
func (c *Cache) Begin(now time.Time, names []string) []string {
	sorted := slices.Clone(names)
	sort.Strings(sorted)
	sorted = slices.Compact(sorted)
	var start []string
	for _, n := range sorted {
		if e, ok := c.entries[n]; ok {
			c.tick++
			e.used = c.tick
			if now.Before(e.expires) {
				continue
			}
		}
		if c.inflight[n] || len(c.inflight) >= MaxInFlight {
			continue
		}
		c.inflight[n] = true
		start = append(start, n)
	}
	return start
}

// Finish records the end of a lookup. Answers are unmapped, checked, sorted
// and cut to MaxAnswers. On an error the last answer stays (a name that
// stopped answering keeps its peers' candidates) and is tried again after
// FailureTTL; with none, the empty answer is held for FailureTTL. It reports
// whether the answer the plan sees changed, which is the signal to plan again.
func (c *Cache) Finish(now time.Time, name string, addrs []netip.Addr, err error) (changed bool) {
	delete(c.inflight, name)
	old, had := c.entries[name]
	var oldAddrs []netip.Addr
	if had {
		oldAddrs = old.addrs
	}
	if err != nil {
		if !had {
			c.put(name, nil, now.Add(FailureTTL))
		} else {
			old.expires = now.Add(FailureTTL)
		}
		return false
	}
	var good []netip.Addr
	for _, a := range addrs {
		if c.check.Allowed(a) {
			good = append(good, a.Unmap())
		}
	}
	slices.SortFunc(good, netip.Addr.Compare)
	good = slices.Compact(good)
	if len(good) > MaxAnswers {
		good = good[:MaxAnswers]
	}
	ttl := AnswerTTL
	if len(good) == 0 {
		ttl = FailureTTL
	}
	c.put(name, good, now.Add(ttl))
	return !slices.Equal(oldAddrs, good)
}

func (c *Cache) put(name string, addrs []netip.Addr, expires time.Time) {
	c.tick++
	if e, ok := c.entries[name]; ok {
		e.addrs, e.expires, e.used = addrs, expires, c.tick
		return
	}
	c.entries[name] = &cacheEntry{addrs: addrs, expires: expires, used: c.tick}
	for len(c.entries) > MaxNames {
		var victim string
		var oldest uint64
		for n, e := range c.entries {
			if victim == "" || e.used < oldest {
				victim, oldest = n, e.used
			}
		}
		delete(c.entries, victim)
	}
}

// Resolved is the cache as Plan takes it: every name held, answers included
// past their time (they are replaced by the next lookup, so a candidate set
// does not flicker every five minutes). The slices are copies.
func (c *Cache) Resolved() map[string][]netip.Addr {
	out := make(map[string][]netip.Addr, len(c.entries))
	for n, e := range c.entries {
		out[n] = slices.Clone(e.addrs)
	}
	return out
}

// LookupFunc resolves one name. It must honour ctx.
type LookupFunc func(ctx context.Context, host string) ([]netip.Addr, error)

// Resolver is the shell around Cache: it runs the lookups, at most MaxInFlight
// at once, each under LookupTime, and signals when an answer changes.
type Resolver struct {
	lookup  LookupFunc
	now     func() time.Time
	timeout time.Duration

	mu      sync.Mutex
	cache   *Cache
	wanted  []string
	changed chan struct{}
	wg      sync.WaitGroup
}

// NewResolver returns a resolver. now is the clock, passed in so tests own it.
func NewResolver(lookup LookupFunc, now func() time.Time, check AddrCheck) *Resolver {
	return &Resolver{lookup: lookup, now: now, timeout: LookupTime, cache: NewCache(check), changed: make(chan struct{}, 1)}
}

// Want sets the names the adverts mention and starts the lookups that are due.
// It does not wait for them.
func (r *Resolver) Want(ctx context.Context, names []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.wanted = slices.Clone(names)
	r.startLocked(ctx)
}

func (r *Resolver) startLocked(ctx context.Context) {
	for _, n := range r.cache.Begin(r.now(), r.wanted) {
		r.wg.Add(1)
		go r.run(ctx, n)
	}
}

func (r *Resolver) run(ctx context.Context, name string) {
	defer r.wg.Done()
	lctx, cancel := context.WithTimeout(ctx, r.timeout)
	addrs, err := r.lookup(lctx, name)
	cancel()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cache.Finish(r.now(), name, addrs, err) {
		select {
		case r.changed <- struct{}{}:
		default:
		}
	}
	if ctx.Err() == nil {
		r.startLocked(ctx)
	}
}

// Changed signals, once however many answers changed, that the plan should be
// made again.
func (r *Resolver) Changed() <-chan struct{} { return r.changed }

// Resolved is the cache for Plan.
func (r *Resolver) Resolved() map[string][]netip.Addr {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cache.Resolved()
}

// Wait returns when every started lookup has finished. Cancel the context
// given to Want first.
func (r *Resolver) Wait() { r.wg.Wait() }
