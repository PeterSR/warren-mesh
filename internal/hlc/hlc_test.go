package hlc

import (
	"sort"
	"testing"
	"time"
)

func TestTextOrderIsTimeOrder(t *testing.T) {
	ts := []Time{{Wall: 5}, {Wall: 1, Counter: 9}, {Wall: 1764582011123456789}, {Wall: 1764582011123456789, Counter: 2}, {Wall: 10}}
	strs := make([]string, len(ts))
	for i, x := range ts {
		strs[i] = x.String()
	}
	sort.Strings(strs)
	sort.Slice(ts, func(i, j int) bool { return ts[i].Before(ts[j]) })
	for i := range ts {
		if ts[i].String() != strs[i] {
			t.Fatalf("order mismatch at %d: %s vs %s", i, ts[i], strs[i])
		}
	}
}

func TestParseRoundTripAndErrors(t *testing.T) {
	x := Time{Wall: 1764582011123456789, Counter: 3}
	p, err := Parse(x.String())
	if err != nil || p != x {
		t.Fatalf("round trip: %v %v", p, err)
	}
	for _, bad := range []string{"", "1/2", "0000000000000000000a/00001", "00000000000000000001/1", "00000000000000000001-00001", "-0000000000000000001/00001", "00000000000000000001/99999", "+0000000000000000001/00001", "00000000000000000001/+0001"} {
		if _, err := Parse(bad); err == nil {
			t.Errorf("Parse(%q) accepted", bad)
		}
	}
}

func TestNowIsMonotonicWithStuckClock(t *testing.T) {
	fixed := time.Unix(100, 0)
	c := New(func() time.Time { return fixed })
	prev := c.Now()
	for i := 0; i < 70000; i++ {
		n := c.Now()
		if !prev.Before(n) {
			t.Fatalf("not increasing: %v then %v", prev, n)
		}
		prev = n
	}
}

func TestObserveMovesForwardNotBack(t *testing.T) {
	now := time.Unix(100, 0)
	c := New(func() time.Time { return now })
	a := c.Now()
	c.Observe(Time{Wall: a.Wall + 1000})
	b := c.Now()
	if b.Wall != a.Wall+1000 || b.Counter != 1 {
		t.Fatalf("after observe: %v", b)
	}
	c.Observe(Time{Wall: 1})
	d := c.Now()
	if !b.Before(d) {
		t.Fatalf("went back: %v then %v", b, d)
	}
}

func TestTooFarAhead(t *testing.T) {
	local := time.Unix(1000, 0)
	at := func(s int64) Time { return Time{Wall: time.Unix(s, 0).UnixNano()} }
	if TooFarAhead(at(1050), local, time.Minute) {
		t.Error("50s ahead with 60s slack flagged")
	}
	if !TooFarAhead(at(1070), local, time.Minute) {
		t.Error("70s ahead not flagged")
	}
}
