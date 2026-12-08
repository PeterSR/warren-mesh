package wglink

import (
	"context"
	"net/netip"
	"slices"
	"sync"
	"time"
)

// Resolver limits.
const (
	MaxAnswers  = 4
	MaxInFlight = 4
	MaxNames    = 1024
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
	wanted   map[string]bool
	first    map[string]time.Time // when a wanted name was first wanted
	over     int
	tick     uint64
}

type cacheEntry struct {
	addrs   []netip.Addr
	expires time.Time
	used    uint64
}

// NewCache returns an empty cache whose answers pass check. It panics if
// check has no tunnel prefix: that is a wiring mistake, not a runtime state.
func NewCache(check AddrCheck) *Cache {
	if !check.Valid() {
		panic("wglink: NewCache needs an address check with the tunnel prefix")
	}
	return &Cache{check: check, entries: map[string]*cacheEntry{}, inflight: map[string]bool{}, wanted: map[string]bool{}, first: map[string]time.Time{}}
}

// Begin sets the wanted names and says which of them to look up now. names is
// the whole set the current plan needs (Plan's names), lower case, in priority
// order. At most MaxNames of them, the first in that order, are wanted; the rest
// are not looked up (Over says how many). A wanted name is never evicted, so the
// work is bounded by construction: each wanted name is looked up again only once
// its answer is due, and at most MaxInFlight lookups run. Free slots go to the
// name that has waited longest, on one clock: a name with no answer waits from
// when it was first wanted, a held name from its due time; ties go to the name
// earlier in names, so names that hang or churn cannot starve the others. The
// answer lists the names to look up now, in that order; they are now in flight.
// Names held but no longer wanted are kept (least recently used first out)
// until the room is needed. After Finish, call Begin again with the same names
// to start a lookup that was waiting for the slot (Resolver does).
func (c *Cache) Begin(now time.Time, names []string) []string {
	list := make([]string, 0, len(names))
	seen := make(map[string]bool, len(names))
	for _, n := range names {
		if !seen[n] {
			seen[n] = true
			list = append(list, n)
		}
	}
	c.over = max(0, len(list)-MaxNames)
	list = list[:len(list)-c.over]
	c.wanted = make(map[string]bool, len(list))
	first := make(map[string]time.Time, len(list))
	type due struct {
		name string
		at   time.Time
		idx  int
	}
	var dues []due
	for i, n := range list {
		c.wanted[n] = true
		if t, ok := c.first[n]; ok {
			first[n] = t
		} else {
			first[n] = now
		}
		e, has := c.entries[n]
		at := first[n]
		if has {
			c.tick++
			e.used = c.tick
			if now.Before(e.expires) {
				continue
			}
			at = e.expires
		}
		if c.inflight[n] {
			continue
		}
		dues = append(dues, due{n, at, i})
	}
	c.first = first
	slices.SortFunc(dues, func(a, b due) int {
		if !a.at.Equal(b.at) {
			return a.at.Compare(b.at)
		}
		return a.idx - b.idx
	})
	var start []string
	for _, d := range dues {
		if len(c.inflight) >= MaxInFlight {
			break
		}
		c.inflight[d.name] = true
		start = append(start, d.name)
	}
	return start
}

// Over is how many wanted names the last Begin left out for being over MaxNames.
func (c *Cache) Over() int { return c.over }

// NextDue is the earliest time after now at which a held, wanted answer that is
// not being looked up falls due, so a shell can arm one timer to call Begin
// again then. It reports false when there is none. Only future times count: a
// name that is already due but waits for a lookup slot is started by Finish when
// a slot frees, and a name with no entry is started by Begin or Finish, so a
// timer on a past time would only spin.
func (c *Cache) NextDue(now time.Time) (time.Time, bool) {
	var next time.Time
	found := false
	for n := range c.wanted {
		e, ok := c.entries[n]
		if !ok || c.inflight[n] || !e.expires.After(now) {
			continue
		}
		if !found || e.expires.Before(next) {
			next, found = e.expires, true
		}
	}
	return next, found
}

// Finish records the end of a lookup. Answers are unmapped, checked, sorted
// and cut to MaxAnswers. On an error the last answer stays (a name that
// stopped answering keeps its peers' candidates) and is tried again after
// FailureTTL; with none, the empty answer is held for FailureTTL. It reports
// whether the answer the plan sees changed. A direct user of Cache must call
// Begin again after Finish to start the lookups that were waiting for the slot.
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
			if !c.wanted[n] && (victim == "" || e.used < oldest) {
				victim, oldest = n, e.used
			}
		}
		if victim == "" {
			break // everything held is wanted, and at most MaxNames are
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
// at once, each under LookupTime, and wakes its owner when one finishes.
//
// The contract for the run loop, in one place. After each plan, call Want with
// Plan's names. Then wait for the first of: a watch answer or poll change (plan
// again), Wake (plan again: Resolved may have changed; applying an identical
// plan changes nothing), and a timer. Arm that timer at NextDue (a future time,
// if there is one) after every Want, Refresh and Wake. When it fires, call
// Refresh, or Want again with the current names, which starts the same due
// lookups (the plugin does the second: it plans on every event). Wake fires after every finished lookup, changed answer or not, because
// a lookup in flight when the timer was armed leaves NextDue without its next
// due time until it finishes; re-arming on Wake is what keeps a failed lookup
// retried after its hold. The context given to Want and Refresh is the run's:
// it outlives every lookup, and nothing is called after it is cancelled.
type Resolver struct {
	lookup  LookupFunc
	now     func() time.Time
	timeout time.Duration

	mu     sync.Mutex
	cache  *Cache
	wanted []string
	wake   chan struct{}
	wg     sync.WaitGroup
}

// NewResolver returns a resolver. now is the clock, passed in so tests own it.
func NewResolver(lookup LookupFunc, now func() time.Time, check AddrCheck) *Resolver {
	return &Resolver{lookup: lookup, now: now, timeout: LookupTime, cache: NewCache(check), wake: make(chan struct{}, 1)}
}

// Want sets the names wanted, which must be Plan's names in Plan's order and nothing else, and
// starts the lookups that are due. It does not wait for them. ctx is the run's
// context: lookups, and the ones they start in turn, run under it, so it must
// outlive them and be cancelled only at the end of the run. Do not call Want
// after cancelling it, or concurrently with Wait.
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
	r.cache.Finish(r.now(), name, addrs, err)
	select {
	case r.wake <- struct{}{}:
	default:
	}
	if ctx.Err() == nil {
		r.startLocked(ctx)
	}
}

// Refresh starts the lookups that are due for the names last wanted, for a
// timer armed from NextDue. The same rules as Want apply to ctx.
func (r *Resolver) Refresh(ctx context.Context) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.startLocked(ctx)
}

// NextDue is Cache.NextDue at the resolver's clock, under its lock: the next
// future time to call Refresh at.
func (r *Resolver) NextDue() (time.Time, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cache.NextDue(r.now())
}

// Over is how many wanted names the last Want or Refresh left out for being over
// MaxNames, for the shell to log.
func (r *Resolver) Over() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cache.Over()
}

// Wake signals, once however many lookups finished since it was last read,
// that the run loop should plan again and re-arm its timer from NextDue.
func (r *Resolver) Wake() <-chan struct{} { return r.wake }

// Resolved is the cache for Plan.
func (r *Resolver) Resolved() map[string][]netip.Addr {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cache.Resolved()
}

// Wait returns when every started lookup has finished, the ones they started
// included. Cancel the context given to Want first, and make no Want or
// Refresh call during or after it.
func (r *Resolver) Wait() { r.wg.Wait() }
