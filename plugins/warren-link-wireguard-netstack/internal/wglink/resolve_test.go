package wglink

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

var t0 = time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

func addrs(ss ...string) []netip.Addr {
	var out []netip.Addr
	for _, s := range ss {
		out = append(out, netip.MustParseAddr(s))
	}
	return out
}

func names(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("h%03d.example.org", i)
	}
	return out
}

func TestCacheInFlightCap(t *testing.T) {
	c := NewCache(testCheck)
	all := names(10)
	first := c.Begin(t0, all)
	if !reflect.DeepEqual(first, all[:4]) {
		t.Fatalf("started %v", first)
	}
	if again := c.Begin(t0, all); len(again) != 0 {
		t.Errorf("started %v with 4 in flight", again)
	}
	c.Finish(t0, all[1], addrs("203.0.113.1"), nil)
	if next := c.Begin(t0, all); !reflect.DeepEqual(next, all[4:5]) {
		t.Errorf("started %v", next)
	}
}

func TestCacheAnswerRules(t *testing.T) {
	c := NewCache(testCheck)
	c.Begin(t0, []string{"a.example.org"})
	in := addrs("203.0.113.9", "127.0.0.1", "::ffff:224.0.0.1", "fd05:5df1:1e1::7", "169.254.1.1", "::ffff:203.0.113.2",
		"203.0.113.2", "203.0.113.4", "203.0.113.3", "203.0.113.8", "203.0.113.7")
	if !c.Finish(t0, "a.example.org", in, nil) {
		t.Error("first answer is not a change")
	}
	want := addrs("203.0.113.2", "203.0.113.3", "203.0.113.4", "203.0.113.7")
	if got := c.Resolved()["a.example.org"]; !reflect.DeepEqual(got, want) {
		t.Errorf("answer %v", got)
	}
	// The same set in another order is not a change.
	c.Begin(t0.Add(AnswerTTL), []string{"a.example.org"})
	if c.Finish(t0.Add(AnswerTTL), "a.example.org", addrs("203.0.113.7", "203.0.113.4", "203.0.113.3", "203.0.113.2"), nil) {
		t.Error("a reordered answer signalled")
	}
	c.Begin(t0.Add(2*AnswerTTL), []string{"a.example.org"})
	if !c.Finish(t0.Add(2*AnswerTTL), "a.example.org", addrs("203.0.113.2"), nil) {
		t.Error("a new answer did not signal")
	}
}

func TestCacheAnswerCapAtExactlyFiveGood(t *testing.T) {
	c := NewCache(testCheck)
	c.Begin(t0, []string{"a"})
	c.Finish(t0, "a", addrs("203.0.113.5", "203.0.113.4", "203.0.113.3", "203.0.113.2", "203.0.113.1"), nil)
	if got := c.Resolved()["a"]; !reflect.DeepEqual(got, addrs("203.0.113.1", "203.0.113.2", "203.0.113.3", "203.0.113.4")) {
		t.Errorf("answer %v", got)
	}
}

func TestCacheLoopbackAllowed(t *testing.T) {
	c := NewCache(AddrCheck{Tunnel: testCheck.Tunnel, AllowLoopback: true})
	c.Begin(t0, []string{"a"})
	c.Finish(t0, "a", addrs("::ffff:127.0.0.1"), nil)
	if got := c.Resolved()["a"]; !reflect.DeepEqual(got, addrs("127.0.0.1")) {
		t.Errorf("answer %v", got)
	}
}

func TestCacheTTL(t *testing.T) {
	c := NewCache(testCheck)
	n := []string{"a.example.org"}
	c.Begin(t0, n)
	c.Finish(t0, n[0], addrs("203.0.113.1"), nil)
	if got := c.Begin(t0.Add(AnswerTTL-time.Second), n); len(got) != 0 {
		t.Errorf("looked up before the answer's time: %v", got)
	}
	if got := c.Begin(t0.Add(AnswerTTL), n); !reflect.DeepEqual(got, n) {
		t.Errorf("not looked up at the answer's time: %v", got)
	}
	// The old answer is still served while the lookup runs.
	if got := c.Resolved()[n[0]]; !reflect.DeepEqual(got, addrs("203.0.113.1")) {
		t.Errorf("answer %v", got)
	}
}

func TestCacheFailures(t *testing.T) {
	c := NewCache(testCheck)
	n := []string{"a.example.org"}
	c.Begin(t0, n)
	if c.Finish(t0, n[0], nil, errors.New("no such host")) {
		t.Error("a first failure signalled")
	}
	if got, ok := c.Resolved()[n[0]]; !ok || len(got) != 0 {
		t.Errorf("failed name is not held as empty: %v %v", got, ok)
	}
	if got := c.Begin(t0.Add(FailureTTL-time.Second), n); len(got) != 0 {
		t.Errorf("retried too soon: %v", got)
	}
	if got := c.Begin(t0.Add(FailureTTL), n); len(got) != 1 {
		t.Errorf("not retried: %v", got)
	}
	c.Finish(t0.Add(FailureTTL), n[0], addrs("203.0.113.1"), nil)
	// A later failure keeps the good answer.
	now := t0.Add(FailureTTL + AnswerTTL)
	c.Begin(now, n)
	if c.Finish(now, n[0], nil, errors.New("timeout")) {
		t.Error("a failure signalled")
	}
	if got := c.Resolved()[n[0]]; !reflect.DeepEqual(got, addrs("203.0.113.1")) {
		t.Errorf("answer lost: %v", got)
	}
	// An answer whose every address fails the check is held as empty, and is a change from a good one.
	now = now.Add(FailureTTL)
	c.Begin(now, n)
	if !c.Finish(now, n[0], addrs("127.0.0.1"), nil) {
		t.Error("an emptied answer did not signal")
	}
	if got := c.Resolved()[n[0]]; len(got) != 0 {
		t.Errorf("answer %v", got)
	}
}

func TestCacheLRU(t *testing.T) {
	c := NewCache(testCheck)
	all := names(MaxNames + 1)
	fill := func(ns []string, at time.Time) {
		for _, n := range ns {
			c.Begin(at, []string{n})
			c.Finish(at, n, addrs("203.0.113.1"), nil)
		}
	}
	fill(all[:MaxNames], t0)
	// Use the first name, so the second is the least recently used.
	c.Begin(t0, all[:1])
	fill(all[MaxNames:], t0)
	got := c.Resolved()
	if len(got) != MaxNames {
		t.Fatalf("%d names held", len(got))
	}
	if _, ok := got[all[0]]; !ok {
		t.Error("the recently used name was evicted")
	}
	if _, ok := got[all[1]]; ok {
		t.Error("the least recently used name stayed")
	}
	if _, ok := got[all[MaxNames]]; !ok {
		t.Error("the new name is missing")
	}
}

func TestCacheResolvedIsACopy(t *testing.T) {
	c := NewCache(testCheck)
	c.Begin(t0, []string{"a"})
	c.Finish(t0, "a", addrs("203.0.113.1"), nil)
	c.Resolved()["a"][0] = netip.MustParseAddr("1.1.1.1")
	if got := c.Resolved()["a"]; got[0] != netip.MustParseAddr("203.0.113.1") {
		t.Error("the cache was changed through its snapshot")
	}
}

// lookups is a stub lookup that blocks every call until released.
type lookups struct {
	mu      sync.Mutex
	started chan string
	release map[string]chan struct{}
	cur     atomic.Int32
	max     atomic.Int32
	answer  map[string][]netip.Addr
	err     map[string]error
	deadl   atomic.Bool
}

func newLookups(ns []string) *lookups {
	l := &lookups{started: make(chan string, len(ns)+8), release: map[string]chan struct{}{},
		answer: map[string][]netip.Addr{}, err: map[string]error{}}
	for _, n := range ns {
		l.release[n] = make(chan struct{})
	}
	return l
}

func (l *lookups) lookup(ctx context.Context, host string) ([]netip.Addr, error) {
	if _, ok := ctx.Deadline(); ok {
		l.deadl.Store(true)
	}
	c := l.cur.Add(1)
	defer l.cur.Add(-1)
	for {
		m := l.max.Load()
		if c <= m || l.max.CompareAndSwap(m, c) {
			break
		}
	}
	l.started <- host
	select {
	case <-l.release[host]:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.answer[host], l.err[host]
}

func TestResolverBoundedAndSignals(t *testing.T) {
	ns := names(10)
	l := newLookups(ns)
	for _, n := range ns {
		l.answer[n] = addrs("203.0.113.1")
	}
	var clock atomic.Int64
	r := NewResolver(l.lookup, func() time.Time { return t0.Add(time.Duration(clock.Load())) }, testCheck)
	ctx := t.Context()
	r.Want(ctx, ns)
	for i := 0; i < 4; i++ {
		testwait.Recv(t, l.started, "a lookup to start")
	}
	if l.cur.Load() != 4 {
		t.Fatalf("%d in flight", l.cur.Load())
	}
	// Release in order; each finished lookup lets the next name start.
	for i := 0; i < 10; i++ {
		close(l.release[ns[i]])
		if i+4 < 10 {
			testwait.Recv(t, l.started, "the next lookup to start")
		}
	}
	testwait.For(t, "ten answers", func() bool {
		select {
		case <-r.Wake():
		default:
		}
		res := r.Resolved()
		n := 0
		for _, a := range res {
			if len(a) > 0 {
				n++
			}
		}
		return n == 10
	})
	r.Wait()
	if m := l.max.Load(); m > MaxInFlight {
		t.Errorf("%d lookups ran at once", m)
	}
	if !l.deadl.Load() {
		t.Error("a lookup ran without a deadline")
	}
}

func TestResolverLateAnswerSignals(t *testing.T) {
	ns := []string{"a.example.org"}
	l := newLookups(ns)
	l.answer[ns[0]] = addrs("203.0.113.1")
	r := NewResolver(l.lookup, func() time.Time { return t0 }, testCheck)
	ctx := t.Context()
	r.Want(ctx, ns)
	testwait.Recv(t, l.started, "lookup")
	if len(r.Resolved()[ns[0]]) != 0 {
		t.Fatal("answered before the lookup finished")
	}
	select {
	case <-r.Wake():
		t.Fatal("signalled before an answer")
	default:
	}
	close(l.release[ns[0]])
	testwait.Recv(t, r.Wake(), "the change signal")
	if got := r.Resolved()[ns[0]]; !reflect.DeepEqual(got, addrs("203.0.113.1")) {
		t.Errorf("answer %v", got)
	}
	// A repeat Want inside the answer's life starts nothing.
	r.Want(ctx, ns)
	r.Wait()
	select {
	case n := <-l.started:
		t.Errorf("looked up %s again", n)
	default:
	}
}

func TestResolverCancel(t *testing.T) {
	ns := names(6)
	l := newLookups(ns)
	r := NewResolver(l.lookup, func() time.Time { return t0 }, testCheck)
	ctx, cancel := context.WithCancel(t.Context())
	r.Want(ctx, ns)
	for i := 0; i < 4; i++ {
		testwait.Recv(t, l.started, "lookup")
	}
	cancel()
	r.Wait()
	select {
	case n := <-l.started:
		t.Errorf("%s started after cancel", n)
	default:
	}
	if l.cur.Load() != 0 {
		t.Error("lookups still running")
	}
}

func TestCacheFailureHoldKeepsOldAnswerOffLookups(t *testing.T) {
	c := NewCache(testCheck)
	n := []string{"a.example.org"}
	c.Begin(t0, n)
	c.Finish(t0, n[0], addrs("203.0.113.1"), nil)
	due := t0.Add(AnswerTTL)
	if got := c.Begin(due, n); len(got) != 1 {
		t.Fatalf("not due at its time: %v", got)
	}
	c.Finish(due, n[0], nil, errors.New("timeout"))
	if got := c.Begin(due.Add(FailureTTL-time.Second), n); len(got) != 0 {
		t.Errorf("looked up again %v after a failure, inside the hold", got)
	}
	if got := c.Begin(due.Add(FailureTTL), n); len(got) != 1 {
		t.Errorf("not looked up when the hold ended: %v", got)
	}
}

func TestCacheEmptyAnswerHold(t *testing.T) {
	c := NewCache(testCheck)
	n := []string{"a.example.org"}
	c.Begin(t0, n)
	// Every address fails the check: held as empty for FailureTTL, not AnswerTTL and not at once.
	c.Finish(t0, n[0], addrs("127.0.0.1", "224.0.0.1"), nil)
	if got := c.Begin(t0.Add(FailureTTL-time.Second), n); len(got) != 0 {
		t.Errorf("looked up inside the hold: %v", got)
	}
	if got := c.Begin(t0.Add(FailureTTL), n); len(got) != 1 {
		t.Errorf("not looked up when the hold ended: %v", got)
	}
	// An answer with no addresses at all is held the same way.
	c.Finish(t0.Add(FailureTTL), n[0], nil, nil)
	if got := c.Begin(t0.Add(2*FailureTTL-time.Second), n); len(got) != 0 {
		t.Errorf("looked up inside the hold: %v", got)
	}
	if got := c.Begin(t0.Add(2*FailureTTL), n); len(got) != 1 {
		t.Errorf("not looked up when the hold ended: %v", got)
	}
}

func TestCacheBoundedWorkOverTheCap(t *testing.T) {
	c := NewCache(testCheck)
	all := names(MaxNames + 44)
	lookups := 0
	for round := 0; round < 5000; round++ { // a frozen clock, answers at once
		start := c.Begin(t0, all)
		if len(start) == 0 {
			break
		}
		for _, n := range start {
			lookups++
			c.Finish(t0, n, addrs("203.0.113.1"), nil)
		}
	}
	if lookups != MaxNames {
		t.Errorf("%d lookups for 1068 names, want %d", lookups, MaxNames)
	}
	if c.Over() != 44 {
		t.Errorf("over %d", c.Over())
	}
	held := c.Resolved()
	for _, n := range all[:MaxNames] {
		if _, ok := held[n]; !ok {
			t.Fatalf("wanted name %s was evicted", n)
		}
	}
	// Once due, each wanted name is looked up exactly once more.
	later := t0.Add(AnswerTTL)
	again := 0
	for round := 0; round < 5000; round++ {
		start := c.Begin(later, all)
		if len(start) == 0 {
			break
		}
		for _, n := range start {
			again++
			c.Finish(later, n, addrs("203.0.113.1"), nil)
		}
	}
	if again != MaxNames {
		t.Errorf("%d refreshes, want %d", again, MaxNames)
	}
}

func TestCacheUnwantedGoBeforeWanted(t *testing.T) {
	c := NewCache(testCheck)
	old := names(MaxNames)
	for _, n := range old {
		c.Begin(t0, []string{n})
		c.Finish(t0, n, addrs("203.0.113.1"), nil)
	}
	// A new plan wants a whole new set of MaxNames names: every old entry may go, no new one may.
	fresh := make([]string, MaxNames)
	for i := range fresh {
		fresh[i] = fmt.Sprintf("n%03d.example.org", i)
	}
	for round := 0; round < 5000; round++ {
		start := c.Begin(t0, fresh)
		if len(start) == 0 {
			break
		}
		for _, n := range start {
			c.Finish(t0, n, addrs("203.0.113.2"), nil)
		}
	}
	held := c.Resolved()
	if len(held) != MaxNames {
		t.Fatalf("%d names held", len(held))
	}
	for _, n := range fresh {
		if _, ok := held[n]; !ok {
			t.Fatalf("wanted name %s is missing", n)
		}
	}
}

func TestResolverBoundedOverTheCap(t *testing.T) {
	ns := names(MaxNames + 44)
	var calls atomic.Int32
	instant := func(ctx context.Context, host string) ([]netip.Addr, error) {
		calls.Add(1)
		return addrs("203.0.113.1"), nil
	}
	r := NewResolver(instant, func() time.Time { return t0 }, testCheck) // a frozen clock
	r.Want(t.Context(), ns)
	r.Wait()
	if got := calls.Load(); got != MaxNames {
		t.Errorf("%d lookups for 1068 names, want %d", got, MaxNames)
	}
	r.Want(t.Context(), ns)
	r.Refresh(t.Context())
	r.Wait()
	if got := calls.Load(); got != MaxNames {
		t.Errorf("%d lookups after wanting them again, want %d", got, MaxNames)
	}
	if len(r.Resolved()) != MaxNames {
		t.Errorf("%d names held", len(r.Resolved()))
	}
}

func TestCacheNextDue(t *testing.T) {
	c := NewCache(testCheck)
	if _, ok := c.NextDue(t0); ok {
		t.Error("an empty cache has a due time")
	}
	n := []string{"a.example.org", "b.example.org", "c.example.org"}
	c.Begin(t0, n)
	if _, ok := c.NextDue(t0); ok {
		t.Error("names in flight have a due time")
	}
	c.Finish(t0.Add(10*time.Second), n[0], addrs("203.0.113.1"), nil)
	c.Finish(t0, n[1], addrs("203.0.113.2"), nil)
	if d, ok := c.NextDue(t0); !ok || !d.Equal(t0.Add(AnswerTTL)) {
		t.Errorf("due %v %v", d, ok)
	}
	// A failure with no answer is due after the failure hold, and is the earliest.
	c.Finish(t0, n[2], nil, errors.New("x"))
	if d, ok := c.NextDue(t0); !ok || !d.Equal(t0.Add(FailureTTL)) {
		t.Errorf("due %v %v", d, ok)
	}
	// Names no longer wanted do not count.
	c.Begin(t0, n[:2])
	if d, ok := c.NextDue(t0); !ok || !d.Equal(t0.Add(AnswerTTL)) {
		t.Errorf("due %v %v", d, ok)
	}
	// Once due, Begin looks the name up and it has no due time while in flight.
	if got := c.Begin(t0.Add(AnswerTTL), n[1:2]); len(got) != 1 {
		t.Fatalf("started %v", got)
	}
	if _, ok := c.NextDue(t0.Add(AnswerTTL)); ok {
		t.Error("a name in flight has a due time")
	}
}

func TestResolverRefreshAtNextDue(t *testing.T) {
	var clock atomic.Int64
	now := func() time.Time { return t0.Add(time.Duration(clock.Load())) }
	var calls atomic.Int32
	r := NewResolver(func(ctx context.Context, host string) ([]netip.Addr, error) {
		return addrs(fmt.Sprintf("203.0.113.%d", calls.Add(1))), nil
	}, now, testCheck)
	ctx := t.Context()
	n := []string{"a.example.org"}
	r.Want(ctx, n)
	r.Wait()
	due, ok := r.NextDue()
	if !ok || !due.Equal(t0.Add(AnswerTTL)) {
		t.Fatalf("due %v %v", due, ok)
	}
	r.Refresh(ctx) // not due yet
	r.Wait()
	if calls.Load() != 1 {
		t.Fatalf("%d lookups before the due time", calls.Load())
	}
	clock.Store(int64(AnswerTTL))
	r.Refresh(ctx)
	r.Wait()
	if calls.Load() != 2 {
		t.Fatalf("%d lookups at the due time", calls.Load())
	}
	if got := r.Resolved()[n[0]]; !reflect.DeepEqual(got, addrs("203.0.113.2")) {
		t.Errorf("answer %v", got)
	}
}

func TestNewCacheNeedsTunnelPrefix(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("no panic")
		}
	}()
	NewCache(AddrCheck{})
}

func TestCacheEvictsUnwantedEvenWhenMoreRecent(t *testing.T) {
	c := NewCache(testCheck)
	wanted := append(names(MaxNames-1), "new.example.org")
	c.Begin(t0, wanted) // sets the wanted names; the lookups are finished by hand below
	for _, n := range wanted[:MaxNames-1] {
		c.Finish(t0, n, addrs("203.0.113.1"), nil)
	}
	// A late answer for a name the plan dropped is the most recently used entry.
	c.Finish(t0, "late.example.org", addrs("203.0.113.2"), nil)
	c.Finish(t0, "new.example.org", addrs("203.0.113.3"), nil)
	held := c.Resolved()
	if _, ok := held["late.example.org"]; ok {
		t.Error("the unwanted name stayed")
	}
	for _, n := range wanted {
		if _, ok := held[n]; !ok {
			t.Fatalf("wanted name %s was evicted", n)
		}
	}
}

func TestCacheNextDueNeverInThePastWhenSlotsAreFull(t *testing.T) {
	c := NewCache(testCheck)
	all := names(5)
	c.Begin(t0, all[4:])
	c.Finish(t0, all[4], addrs("203.0.113.1"), nil) // held, and due at t0+AnswerTTL
	now := t0.Add(AnswerTTL)
	got := c.Begin(now, all)
	if !reflect.DeepEqual(got, all[:4]) {
		t.Fatalf("started %v: names with no answer should take the four slots", got)
	}
	// all[4] is due but every slot is busy: nothing to arm a timer for.
	for i := 0; i < 1000; i++ {
		if d, ok := c.NextDue(now); ok {
			t.Fatalf("NextDue says %v (now is %v) with every slot busy", d, now)
		}
		if again := c.Begin(now, all); len(again) != 0 {
			t.Fatalf("started %v with every slot busy", again)
		}
	}
	// A slot frees: the waiting name starts, and a future due time is reported.
	c.Finish(now, all[0], addrs("203.0.113.2"), nil)
	if got := c.Begin(now, all); !reflect.DeepEqual(got, all[4:]) {
		t.Errorf("started %v", got)
	}
	if d, ok := c.NextDue(now); !ok || !d.Equal(now.Add(AnswerTTL)) {
		t.Errorf("due %v %v", d, ok)
	}
}

func TestCacheLongestWaitingFirst(t *testing.T) {
	c := NewCache(testCheck)
	ns := []string{"d.example.org", "c.example.org", "b.example.org", "a.example.org", "e.example.org", "f.example.org"}
	c.Begin(t0, ns)
	c.Finish(t0.Add(3*time.Second), "c.example.org", addrs("203.0.113.1"), nil)
	c.Finish(t0.Add(1*time.Second), "d.example.org", addrs("203.0.113.1"), nil)
	c.Finish(t0.Add(2*time.Second), "b.example.org", addrs("203.0.113.1"), nil)
	// e and f have no answer, a has none either: those first, all waiting since t0, in the order given; then by due time.
	c.Finish(t0, "a.example.org", nil, errors.New("x")) // held empty until t0+FailureTTL, due first of all held
	now := t0.Add(AnswerTTL + 10*time.Second)
	got := c.Begin(now, ns)
	want := []string{"e.example.org", "f.example.org", "a.example.org", "d.example.org"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("started %v, want %v", got, want)
	}
}

// simulate runs a Cache the way a shell does, jumping from event to event: the
// next lookup to finish, the next time NextDue reports, and the next change of
// the wanted names (every churn, if it is not zero). Names for which hangs says
// so take LookupTime and fail; the others answer at once. answered is called
// for each good answer. No wall clock, no sleeps.
func simulate(c *Cache, end time.Time, names func(now time.Time) []string, churn time.Duration,
	hangs func(string) bool, answered func(name string, now time.Time)) {
	finishAt := map[string]time.Time{}
	for now := t0; !now.After(end); {
		for n, at := range finishAt {
			if at.After(now) {
				continue
			}
			delete(finishAt, n)
			if hangs(n) {
				c.Finish(now, n, nil, context.DeadlineExceeded)
			} else {
				c.Finish(now, n, addrs("203.0.113.1"), nil)
				answered(n, now)
			}
		}
		for _, n := range c.Begin(now, names(now)) {
			if hangs(n) {
				finishAt[n] = now.Add(LookupTime)
			} else {
				finishAt[n] = now
			}
		}
		var next time.Time
		have := false
		consider := func(x time.Time, ok bool) {
			if ok && (!have || x.Before(next)) {
				next, have = x, true
			}
		}
		for _, at := range finishAt {
			consider(at, true)
		}
		consider(c.NextDue(now))
		if churn > 0 {
			consider(t0.Add((now.Sub(t0)/churn+1)*churn), true)
		}
		if !have {
			return
		}
		now = next
	}
}

// Names that hang for a whole lookup time and then fail must not keep an
// honest name from being refreshed on its schedule.
func TestCacheHangingNamesDoNotStarveHonestOnes(t *testing.T) {
	for _, hanging := range []int{8, 28, 40, 100, MaxNames} {
		t.Run(fmt.Sprint(hanging), func(t *testing.T) {
			ns := []string{"home.example.org"}
			for i := 0; i < hanging; i++ {
				ns = append(ns, fmt.Sprintf("%04d.evil.example", i)) // sort before the honest name
			}
			var honest []time.Time
			simulate(NewCache(testCheck), t0.Add(2*time.Hour), func(time.Time) []string { return ns }, 0,
				func(n string) bool { return n != "home.example.org" },
				func(n string, now time.Time) { honest = append(honest, now) })
			if len(honest) < 2 {
				t.Fatalf("honest name looked up %d times in two hours", len(honest))
			}
			// Each lookup waits at most one answer lifetime plus the time the hanging names
			// ahead of it take to clear: n names, MaxInFlight at a time, LookupTime each.
			bound := AnswerTTL + time.Duration(hanging)*LookupTime/MaxInFlight + 2*LookupTime
			for i := 1; i < len(honest); i++ {
				if gap := honest[i].Sub(honest[i-1]); gap > bound {
					t.Errorf("%d hanging names: honest name waited %v between lookups, bound %v", hanging, gap, bound)
				}
			}
			if first := honest[0].Sub(t0); first > bound {
				t.Errorf("first honest lookup after %v", first)
			}
		})
	}
}

// Hostile members republish eight fresh names every ten seconds, and their DNS
// hangs. Names with no answer are served by when they were first wanted, not by
// name, so the honest name (first in Plan's order, sorting after them) is not
// starved, neither for its first lookup nor for its refreshes.
func TestCacheChurningHangingNamesDoNotStarveHonestOnes(t *testing.T) {
	const churn = 10 * time.Second
	names := func(now time.Time) []string {
		epoch := int(now.Sub(t0) / churn)
		ns := []string{"home.example.org"}
		for m := 0; m < 2; m++ {
			for j := 0; j < 8; j++ {
				ns = append(ns, fmt.Sprintf("a%d-%d-%03d.evil.example", m, j, epoch)) // sort before the honest name
			}
		}
		return ns
	}
	var honest []time.Time
	simulate(NewCache(testCheck), t0.Add(time.Hour), names, churn,
		func(n string) bool { return n != "home.example.org" },
		func(n string, now time.Time) { honest = append(honest, now) })
	if len(honest) < 10 {
		t.Fatalf("honest name looked up %d times in an hour", len(honest))
	}
	if honest[0] != t0 {
		t.Errorf("first honest lookup at +%v", honest[0].Sub(t0))
	}
	for i := 1; i < len(honest); i++ {
		if gap := honest[i].Sub(honest[i-1]); gap > AnswerTTL+time.Minute {
			t.Errorf("honest name waited %v between lookups", gap)
		}
	}
}

// The shell contract: after a lookup fails, with no other event, the shell is
// woken, finds the retry time in NextDue, and Refresh at that time looks the
// name up again; and every finished lookup wakes it, changed answer or not.
func TestResolverWakesOnEveryFinishAndRetriesAtTheHold(t *testing.T) {
	var clock atomic.Int64
	now := func() time.Time { return t0.Add(time.Duration(clock.Load())) }
	var calls atomic.Int32
	r := NewResolver(func(ctx context.Context, host string) ([]netip.Addr, error) {
		if calls.Add(1) == 1 {
			return nil, errors.New("DNS is not up yet")
		}
		return addrs("203.0.113.1"), nil
	}, now, testCheck)
	ctx := t.Context()
	woken := func() bool {
		select {
		case <-r.Wake():
			return true
		default:
			return false
		}
	}
	n := []string{"a.example.org"}
	r.Want(ctx, n)
	if _, ok := r.NextDue(); ok {
		// Not a requirement, but it is why the wake matters: the lookup may still be in flight.
		t.Log("lookup already finished")
	}
	r.Wait()
	if !woken() {
		t.Fatal("a failed lookup did not wake the shell")
	}
	due, ok := r.NextDue()
	if !ok || !due.Equal(t0.Add(FailureTTL)) {
		t.Fatalf("due %v %v", due, ok)
	}
	r.Refresh(ctx) // too early
	r.Wait()
	if calls.Load() != 1 {
		t.Fatalf("%d lookups before the hold ended", calls.Load())
	}
	clock.Store(int64(FailureTTL))
	r.Refresh(ctx)
	r.Wait()
	if calls.Load() != 2 || !woken() {
		t.Fatalf("%d lookups at the hold, woken %v", calls.Load(), woken())
	}
	if got := r.Resolved()[n[0]]; !reflect.DeepEqual(got, addrs("203.0.113.1")) {
		t.Errorf("answer %v", got)
	}
	// A refresh that returns the same answer still wakes the shell, which must re-arm its timer.
	clock.Store(int64(FailureTTL + AnswerTTL))
	r.Refresh(ctx)
	r.Wait()
	if calls.Load() != 3 || !woken() {
		t.Errorf("%d lookups, woken %v", calls.Load(), woken())
	}
	if d, ok := r.NextDue(); !ok || !d.Equal(t0.Add(FailureTTL+2*AnswerTTL)) {
		t.Errorf("due %v %v", d, ok)
	}
}

func TestResolverOver(t *testing.T) {
	r := NewResolver(func(ctx context.Context, host string) ([]netip.Addr, error) { return addrs("203.0.113.1"), nil },
		func() time.Time { return t0 }, testCheck)
	r.Want(t.Context(), names(MaxNames+7))
	r.Wait()
	if r.Over() != 7 {
		t.Errorf("over %d", r.Over())
	}
}
