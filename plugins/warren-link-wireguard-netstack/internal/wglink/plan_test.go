package wglink

import (
	"fmt"
	"math/rand"
	"net/netip"
	"reflect"
	"slices"
	"testing"
)

func key(n int) string { return fmt.Sprintf("%064x", n) }

func ap(s string) netip.AddrPort { return netip.MustParseAddrPort(s) }

func testSelf() Self {
	return Self{Node: "ed25519:self", Key: key(1), Prefix: Prefix(vecMesh)}
}

func ad(node string, k int, name string, addrs ...string) Advert {
	a := Advert{Node: node, Key: key(k), Name: name}
	for _, s := range addrs {
		a.Candidates = append(a.Candidates, Candidate{Addr: s, Kind: KindLocal})
	}
	return a
}

func TestPlanSimple(t *testing.T) {
	self := testSelf()
	ads := []Advert{
		ad("n3", 3, "c", "10.0.0.3:7782"),
		ad("n2", 2, "b", "10.0.0.2:7782", "[2001:db8::2]:7782"),
	}
	peers, missing, notes := Plan(self, ads, nil, nil)
	if len(missing) != 0 || len(notes) != 0 {
		t.Fatal(missing, notes)
	}
	if len(peers) != 2 || peers[0].Key != key(2) || peers[1].Key != key(3) {
		t.Fatalf("peers %+v", peers)
	}
	p := peers[0]
	pub, _ := DecodeKey(key(2))
	if p.Name != "b" || p.Contested || p.Addr != TunnelAddr(self.Prefix, pub) || !reflect.DeepEqual(p.Claimants, []string{"n2"}) {
		t.Errorf("peer %+v", p)
	}
	if want := []netip.AddrPort{ap("10.0.0.2:7782"), ap("[2001:db8::2]:7782")}; !reflect.DeepEqual(p.Candidates, want) {
		t.Errorf("candidates %v", p.Candidates)
	}
	if want := []netip.AddrPort{ap("10.0.0.2:7782")}; !reflect.DeepEqual(p.Quiet, want) {
		t.Errorf("quiet %v", p.Quiet)
	}
}

func TestPlanSkipsSelf(t *testing.T) {
	self := testSelf()
	ads := []Advert{
		ad(self.Node, 2, "me", "10.0.0.1:1"),    // own node
		ad("other", 1, "twin", "10.0.0.9:1"),    // own key under another node
		ad("n2", 2, "ok", "10.0.0.2:1"),         // key 2 is not self's key
		{Node: "bad", Key: "nothex", Name: "x"}, // invalid key
		ad("n3", 3, "three"),                    // no candidates
	}
	peers, _, _ := Plan(self, ads, nil, nil)
	var keys []string
	for _, p := range peers {
		keys = append(keys, p.Key)
	}
	if !reflect.DeepEqual(keys, []string{key(2), key(3)}) {
		t.Fatalf("keys %v", keys)
	}
	if peers[0].Contested || !reflect.DeepEqual(peers[0].Claimants, []string{"n2"}) {
		t.Errorf("own node's advert counted: %+v", peers[0])
	}
	if len(peers[1].Candidates) != 0 || len(peers[1].Quiet) != 0 {
		t.Errorf("empty peer %+v", peers[1])
	}
	// The skips are silent: no note, in particular no tunnel-address collision with self.
	if _, _, notes := Plan(self, ads, nil, nil); len(notes) != 0 {
		t.Errorf("notes %q", notes)
	}
}

func TestPlanLearnedFirst(t *testing.T) {
	ads := []Advert{ad("n2", 2, "b", "10.0.0.2:1", "10.0.0.3:1")}
	learned := map[string]netip.AddrPort{key(2): ap("198.51.100.7:4000"), key(9): ap("1.1.1.1:1")}
	peers, _, _ := Plan(testSelf(), ads, learned, nil)
	if len(peers) != 1 {
		t.Fatal(peers)
	}
	want := []netip.AddrPort{ap("198.51.100.7:4000"), ap("10.0.0.2:1"), ap("10.0.0.3:1")}
	if !reflect.DeepEqual(peers[0].Candidates, want) {
		t.Errorf("candidates %v", peers[0].Candidates)
	}
	if want := []netip.AddrPort{ap("198.51.100.7:4000"), ap("10.0.0.2:1")}; !reflect.DeepEqual(peers[0].Quiet, want) {
		t.Errorf("quiet %v", peers[0].Quiet)
	}
	// A learned endpoint the advert also lists is not repeated.
	learned[key(2)] = ap("10.0.0.3:1")
	peers, _, _ = Plan(testSelf(), ads, learned, nil)
	if want := []netip.AddrPort{ap("10.0.0.3:1"), ap("10.0.0.2:1")}; !reflect.DeepEqual(peers[0].Candidates, want) {
		t.Errorf("candidates %v", peers[0].Candidates)
	}
}

func TestPlanContestedKeepsRealClaimant(t *testing.T) {
	var ads []Advert
	real := ad("n-real", 2, "real", "203.0.113.1:7782", "203.0.113.2:7782", "203.0.113.3:7782")
	ads = append(ads, real)
	for i := 0; i < 10; i++ {
		var addrs []string
		for j := 0; j < 8; j++ {
			addrs = append(addrs, fmt.Sprintf("10.%d.0.%d:1", i, j))
		}
		ads = append(ads, ad(fmt.Sprintf("n-bogus-%02d", i), 2, "bogus", addrs...))
	}
	learned := map[string]netip.AddrPort{key(2): ap("203.0.113.1:7782")}
	peers, _, notes := Plan(testSelf(), ads, learned, nil)
	if len(peers) != 1 {
		t.Fatal(peers)
	}
	p := peers[0]
	if !p.Contested || p.Name != "" || len(p.Claimants) != 11 || !slices.IsSorted(p.Claimants) {
		t.Errorf("peer %+v", p)
	}
	if len(p.Candidates) != 32 {
		t.Errorf("%d candidates", len(p.Candidates))
	}
	if p.Candidates[0] != ap("203.0.113.1:7782") {
		t.Errorf("learned endpoint is not first: %v", p.Candidates[0])
	}
	// Round robin: the real claimant's first two candidates are within the first 3 rounds.
	idx := func(a netip.AddrPort) int { return slices.Index(p.Candidates, a) }
	if i := idx(ap("203.0.113.2:7782")); i < 0 || i > 1+2*11 {
		t.Errorf("real claimant's second candidate at %d", i)
	}
	// Quiet: learned plus the first candidate of each claimant (the real one's is the learned one).
	if len(p.Quiet) != 11 || p.Quiet[0] != ap("203.0.113.1:7782") {
		t.Errorf("quiet %v", p.Quiet)
	}
	if want := fmt.Sprintf("key %s claimed by 11 members", key(2)); notes[0] != want {
		t.Errorf("notes %q", notes)
	}
}

func TestPlanRoundRobinOrder(t *testing.T) {
	ads := []Advert{
		ad("a", 2, "x", "10.0.0.1:1", "10.0.0.2:1"),
		ad("b", 2, "y", "10.0.1.1:1", "10.0.0.1:1", "10.0.1.3:1"),
	}
	peers, _, _ := Plan(testSelf(), ads, nil, nil)
	want := []netip.AddrPort{ap("10.0.0.1:1"), ap("10.0.1.1:1"), ap("10.0.0.2:1"), ap("10.0.1.3:1")}
	if !reflect.DeepEqual(peers[0].Candidates, want) {
		t.Errorf("candidates %v", peers[0].Candidates)
	}
	if want := []netip.AddrPort{ap("10.0.0.1:1"), ap("10.0.1.1:1")}; !reflect.DeepEqual(peers[0].Quiet, want) {
		t.Errorf("quiet %v", peers[0].Quiet)
	}
}

func TestPlanQuietWhenFirstIsShared(t *testing.T) {
	ads := []Advert{ad("a", 2, "x", "10.0.0.1:1"), ad("b", 2, "y", "10.0.0.1:1", "10.0.0.2:1")}
	peers, _, _ := Plan(testSelf(), ads, nil, nil)
	if want := []netip.AddrPort{ap("10.0.0.1:1")}; !reflect.DeepEqual(peers[0].Quiet, want) {
		t.Errorf("quiet %v", peers[0].Quiet)
	}
}

func TestPlanDuplicateNodeAdvert(t *testing.T) {
	ads := []Advert{ad("a", 2, "first", "10.0.0.1:1"), ad("a", 2, "second", "10.0.0.2:1")}
	peers, _, notes := Plan(testSelf(), ads, nil, nil)
	if peers[0].Contested || len(notes) != 0 || peers[0].Name != "first" {
		t.Errorf("%+v %v", peers[0], notes)
	}
}

func TestPlanCap1024ContestedLast(t *testing.T) {
	var ads []Advert
	// 1020 uncontested keys, with larger numbers than the contested ones.
	for i := 0; i < 1020; i++ {
		ads = append(ads, ad(fmt.Sprintf("u%04d", i), 10000+i, "u", "10.0.0.1:1"))
	}
	// 10 contested keys with smaller numbers.
	for i := 0; i < 10; i++ {
		ads = append(ads, ad("c1", 100+i, "c", "10.1.0.1:1"), ad("c2", 100+i, "c", "10.2.0.1:1"))
	}
	peers, _, notes := Plan(testSelf(), ads, nil, nil)
	if len(peers) != MaxPeers {
		t.Fatalf("%d peers", len(peers))
	}
	for i, p := range peers {
		if (i >= 1020) != p.Contested {
			t.Fatalf("peer %d contested=%v", i, p.Contested)
		}
	}
	if !slices.IsSortedFunc(peers[:1020], func(a, b Peer) int { return cmpString(a.Key, b.Key) }) {
		t.Error("uncontested peers are not sorted by key")
	}
	if last := notes[len(notes)-1]; last != "6 keys over the 1024 peer cap are left out" {
		t.Errorf("notes %q", notes[len(notes)-1])
	}
	// Too many uncontested keys push the contested ones out entirely.
	for i := 0; i < 10; i++ {
		ads = append(ads, ad(fmt.Sprintf("v%d", i), 20000+i, "v", "10.0.0.1:1"))
	}
	peers, _, _ = Plan(testSelf(), ads, nil, nil)
	for _, p := range peers {
		if p.Contested {
			t.Fatal("a contested key pushed out an uncontested one")
		}
	}
}

func TestPlanDeterministic(t *testing.T) {
	var ads []Advert
	for i := 0; i < 30; i++ {
		ads = append(ads, ad(fmt.Sprintf("n%02d", i), 2+i%7, "x", fmt.Sprintf("10.0.%d.1:1", i), "host.example.org:9"))
	}
	resolved := map[string][]netip.Addr{"host.example.org": {netip.MustParseAddr("203.0.113.5")}}
	learned := map[string]netip.AddrPort{key(3): ap("1.2.3.4:5")}
	p0, m0, n0 := Plan(testSelf(), ads, learned, resolved)
	rng := rand.New(rand.NewSource(7))
	for i := 0; i < 20; i++ {
		shuffled := slices.Clone(ads)
		rng.Shuffle(len(shuffled), func(a, b int) { shuffled[a], shuffled[b] = shuffled[b], shuffled[a] })
		p1, m1, n1 := Plan(testSelf(), shuffled, learned, resolved)
		if !reflect.DeepEqual(p0, p1) || !reflect.DeepEqual(m0, m1) || !reflect.DeepEqual(n0, n1) {
			t.Fatal("output depends on the order of the adverts")
		}
	}
}

func TestPlanNamesAndResolved(t *testing.T) {
	ads := []Advert{
		ad("a", 2, "x", "b.example.org:7", "10.0.0.1:1", "A.example.org:8"),
		ad("b", 3, "y", "a.example.org:9", "dead.example.org:1"),
	}
	resolved := map[string][]netip.Addr{
		"a.example.org":    {netip.MustParseAddr("203.0.113.1"), netip.MustParseAddr("::ffff:203.0.113.2")},
		"dead.example.org": {},
	}
	peers, names, _ := Plan(testSelf(), ads, nil, resolved)
	// Priority order: each peer's first name (peers by key), then second names.
	allNames := []string{"b.example.org", "a.example.org", "dead.example.org"}
	if !reflect.DeepEqual(names, allNames) {
		t.Errorf("names %v", names)
	}
	if want := []netip.AddrPort{ap("10.0.0.1:1"), ap("203.0.113.1:8"), ap("203.0.113.2:8")}; !reflect.DeepEqual(peers[0].Candidates, want) {
		t.Errorf("candidates %v", peers[0].Candidates)
	}
	if want := []netip.AddrPort{ap("203.0.113.1:9"), ap("203.0.113.2:9")}; !reflect.DeepEqual(peers[1].Candidates, want) {
		t.Errorf("candidates %v", peers[1].Candidates)
	}
	// A name's quiet address is the first one it resolved to.
	if want := []netip.AddrPort{ap("203.0.113.1:9")}; !reflect.DeepEqual(peers[1].Quiet, want) {
		t.Errorf("quiet %v", peers[1].Quiet)
	}
	// The names are wanted whether or not they are held: that is what keeps
	// held answers refreshed.
	_, names, _ = Plan(testSelf(), ads, nil, nil)
	if !reflect.DeepEqual(names, allNames) {
		t.Errorf("names without a cache %v", names)
	}
}

func TestPlanNamesOnlyForKeptPeers(t *testing.T) {
	var ads []Advert
	for i := 0; i < MaxPeers; i++ {
		ads = append(ads, ad(fmt.Sprintf("n%d", i), 10+i, "x", "10.0.0.1:1"))
	}
	ads = append(ads, ad("late", 5000, "x", "left-out.example.org:1"))
	_, names, _ := Plan(testSelf(), ads, nil, nil)
	if len(names) != 0 {
		t.Errorf("names %v", names)
	}
}

func TestPlanCandidateCap(t *testing.T) {
	var addrs []string
	for i := 0; i < 8; i++ {
		addrs = append(addrs, fmt.Sprintf("10.0.0.%d:1", i))
	}
	var ads []Advert
	for i := 0; i < 6; i++ {
		ads = append(ads, ad(fmt.Sprintf("n%d", i), 2, "x", addrs...))
	}
	resolved := map[string][]netip.Addr{}
	peers, _, _ := Plan(testSelf(), ads, nil, resolved)
	if len(peers[0].Candidates) != 8 { // all claimants list the same eight
		t.Errorf("%d candidates", len(peers[0].Candidates))
	}
	var big []string
	for i := 0; i < 8; i++ {
		big = append(big, fmt.Sprintf("big%d.example.org:1", i))
		resolved[fmt.Sprintf("big%d.example.org", i)] = []netip.Addr{
			netip.MustParseAddr(fmt.Sprintf("203.0.113.%d", i*4+1)), netip.MustParseAddr(fmt.Sprintf("203.0.113.%d", i*4+2)),
			netip.MustParseAddr(fmt.Sprintf("203.0.113.%d", i*4+3)), netip.MustParseAddr(fmt.Sprintf("203.0.113.%d", i*4+4))}
	}
	peers, _, _ = Plan(testSelf(), []Advert{ad("a", 2, "x", big...)}, nil, resolved)
	if len(peers[0].Candidates) != MaxPeerCandidates {
		t.Errorf("%d candidates", len(peers[0].Candidates))
	}
}

func TestPlanNamesSkipsSelfAndLeftOut(t *testing.T) {
	self := testSelf()
	ads := []Advert{
		ad(self.Node, 2, "me", "own.example.org:1"),
		ad("twin", 1, "twin", "twin.example.org:1"),
		ad("a", 3, "x", "B.example.org:1", "10.0.0.1:1", "a.example.org:2"),
		ad("b", 4, "y", "b.example.org:3"),
	}
	_, names, _ := Plan(self, ads, nil, nil)
	if want := []string{"b.example.org", "a.example.org"}; !reflect.DeepEqual(names, want) {
		t.Errorf("names %v", names)
	}
}

func TestPlanQuietInsideCandidatesAtCap(t *testing.T) {
	var ads []Advert
	for i := 0; i < 40; i++ {
		ads = append(ads, ad(fmt.Sprintf("n%02d", i), 2, "x", fmt.Sprintf("10.0.%d.1:1", i), fmt.Sprintf("10.1.%d.1:1", i)))
	}
	peers, _, _ := Plan(testSelf(), ads, nil, nil)
	p := peers[0]
	if len(p.Candidates) != MaxPeerCandidates || len(p.Quiet) != MaxPeerCandidates {
		t.Fatalf("%d candidates, %d quiet", len(p.Candidates), len(p.Quiet))
	}
	for _, q := range p.Quiet {
		if !slices.Contains(p.Candidates, q) {
			t.Errorf("quiet address %v is not a candidate", q)
		}
	}
}

func TestPlanMappedLiteralDedupes(t *testing.T) {
	ads := []Advert{ad("a", 2, "x", "[::ffff:10.0.0.1]:1", "10.0.0.1:1", "10.0.0.2:1")}
	peers, _, _ := Plan(testSelf(), ads, nil, nil)
	if want := []netip.AddrPort{ap("10.0.0.1:1"), ap("10.0.0.2:1")}; !reflect.DeepEqual(peers[0].Candidates, want) {
		t.Errorf("candidates %v", peers[0].Candidates)
	}
}

func TestPlanIgnoresInvalidLearned(t *testing.T) {
	ads := []Advert{ad("a", 2, "x", "10.0.0.1:1")}
	peers, _, _ := Plan(testSelf(), ads, map[string]netip.AddrPort{key(2): {}}, nil)
	if want := []netip.AddrPort{ap("10.0.0.1:1")}; !reflect.DeepEqual(peers[0].Candidates, want) || !reflect.DeepEqual(peers[0].Quiet, want) {
		t.Errorf("candidates %v quiet %v", peers[0].Candidates, peers[0].Quiet)
	}
}

func TestPlanTunnelAddressCollision(t *testing.T) {
	self := testSelf()
	selfAddr := self.Addr()
	other := TunnelAddr(self.Prefix, [32]byte{9})
	old := tunnelAddr
	defer func() { tunnelAddr = old }()
	tunnelAddr = func(p netip.Prefix, pub [32]byte) netip.Addr {
		switch pub[31] {
		case 2: // key(2): the address of this node
			return selfAddr
		case 3, 4: // key(3) and key(4) share one
			return other
		}
		return old(p, pub)
	}
	ads := []Advert{ad("n2", 2, "a", "10.0.0.2:1"), ad("n3", 3, "b", "10.0.0.3:1"), ad("n4", 4, "c", "10.0.0.4:1"), ad("n5", 5, "d", "10.0.0.5:1")}
	peers, names, notes := Plan(self, ads, nil, nil)
	var keys []string
	for _, p := range peers {
		keys = append(keys, p.Key)
	}
	if want := []string{key(3), key(5)}; !reflect.DeepEqual(keys, want) {
		t.Errorf("kept %v", keys)
	}
	want := []string{
		fmt.Sprintf("key %s has the tunnel address of this node and is left out", key(2)),
		fmt.Sprintf("key %s has the tunnel address of key %s and is left out", key(4), key(3)),
	}
	if !reflect.DeepEqual(notes, want) {
		t.Errorf("notes %q", notes)
	}
	if len(names) != 0 {
		t.Errorf("names %v", names)
	}
}

func TestPlanDNSClaimantsCannotCrowdOutTheRealHolder(t *testing.T) {
	// Each bogus claimant's first candidate is a name with four answers. The real holder has one literal.
	mk := func(bogus int) ([]Advert, map[string][]netip.Addr) {
		resolved := map[string][]netip.Addr{}
		var ads []Advert
		for i := 0; i < bogus; i++ {
			host := fmt.Sprintf("evil%02d.example.org", i)
			resolved[host] = addrs(fmt.Sprintf("198.51.%d.1", i), fmt.Sprintf("198.51.%d.2", i), fmt.Sprintf("198.51.%d.3", i), fmt.Sprintf("198.51.%d.4", i))
			ads = append(ads, ad(fmt.Sprintf("n-a%02d", i), 2, "bogus", host+":1"))
		}
		return append(ads, ad("n-z-real", 2, "real", "203.0.113.1:7782")), resolved
	}
	real := ap("203.0.113.1:7782")
	for _, bogus := range []int{8, 10, 20, 31} { // fewer than 32 claimants sort before the real holder
		ads, resolved := mk(bogus)
		peers, _, _ := Plan(testSelf(), ads, nil, resolved)
		p := peers[0]
		if !slices.Contains(p.Candidates, real) || !slices.Contains(p.Quiet, real) {
			t.Errorf("%d bogus claimants: the real holder is missing (%d candidates, %d quiet)", bogus, len(p.Candidates), len(p.Quiet))
		}
		if len(p.Candidates) != MaxPeerCandidates && bogus+1 >= MaxPeerCandidates {
			t.Errorf("%d candidates", len(p.Candidates))
		}
		// Each claimant stands for one address in the first round: the quiet set holds one per claimant.
		if len(p.Quiet) != bogus+1 {
			t.Errorf("%d quiet addresses for %d claimants", len(p.Quiet), bogus+1)
		}
	}
	// With a learned endpoint one slot is spent, so 31 claimants fit and 32 do not.
	ads, resolved := mk(31)
	learned := map[string]netip.AddrPort{key(2): ap("192.0.2.9:9")}
	peers, _, _ := Plan(testSelf(), ads, learned, resolved)
	if slices.Contains(peers[0].Candidates, real) {
		t.Error("the bound moved: with a learned endpoint and 31 claimants before it, the holder is expected to miss round 0")
	}
}

func TestPlanNamesPriorityOrder(t *testing.T) {
	// Peers by key; each has several names. Names come out first names first.
	ads := []Advert{
		ad("a", 2, "x", "a1.example.org:1", "a2.example.org:1", "a3.example.org:1"),
		ad("b", 3, "y", "b1.example.org:1", "shared.example.org:1"),
		ad("c", 4, "z", "shared.example.org:1", "c2.example.org:1"),
	}
	_, names, _ := Plan(testSelf(), ads, nil, nil)
	want := []string{"a1.example.org", "b1.example.org", "shared.example.org", "a2.example.org", "c2.example.org", "a3.example.org"}
	if !reflect.DeepEqual(names, want) {
		t.Errorf("names %v", names)
	}
}

func TestPlanHostileNamesCannotPushOutAnHonestFirstName(t *testing.T) {
	var ads []Advert
	// 130 hostile members with 8 names each that sort first: 1040 names, more than the 1024 wanted.
	for i := 0; i < 130; i++ {
		var addrs []string
		for j := 0; j < 8; j++ {
			addrs = append(addrs, fmt.Sprintf("0%03d-%d.evil.example:1", i, j))
		}
		ads = append(ads, ad(fmt.Sprintf("evil%03d", i), 10+i, "evil", addrs...))
	}
	ads = append(ads, ad("honest", 5000, "home", "home.example.org:7782"))
	_, names, _ := Plan(testSelf(), ads, nil, nil)
	if len(names) != 130*8+1 {
		t.Fatalf("%d names", len(names))
	}
	c := NewCache(testCheck)
	done := map[string]bool{}
	for round := 0; round < 5000; round++ {
		start := c.Begin(t0, names)
		if len(start) == 0 {
			break
		}
		for _, n := range start {
			done[n] = true
			c.Finish(t0, n, addrsOf1(), nil)
		}
	}
	if c.Over() != 130*8+1-MaxNames {
		t.Errorf("over %d", c.Over())
	}
	if !done["home.example.org"] {
		t.Error("the honest member's first name was pushed out")
	}
	for i := 0; i < 130; i++ {
		if !done[fmt.Sprintf("0%03d-0.evil.example", i)] {
			t.Errorf("hostile member %d's first name is missing: first names come before second names", i)
		}
	}
}

func addrsOf1() []netip.Addr { return []netip.Addr{netip.MustParseAddr("203.0.113.1")} }

func TestPlanNamesThatCannotFitAreNotWanted(t *testing.T) {
	// 32 claimants whose first candidate is a literal fill the 32 slots: their later names cannot matter.
	var ads []Advert
	for i := 0; i < 32; i++ {
		ads = append(ads, ad(fmt.Sprintf("n%02d", i), 2, "x", fmt.Sprintf("10.0.0.%d:1", i), fmt.Sprintf("late%02d.example.org:1", i)))
	}
	ads = append(ads, ad("n99", 2, "x", "first.example.org:1")) // its first round-0 slot is the 33rd
	_, names, _ := Plan(testSelf(), ads, nil, nil)
	if len(names) != 0 {
		t.Errorf("names %v", names)
	}
	// One claimant with eight unresolved names: each could fill a slot.
	var many []string
	for i := 0; i < 8; i++ {
		many = append(many, fmt.Sprintf("m%d.example.org:1", i))
	}
	_, names, _ = Plan(testSelf(), []Advert{ad("a", 2, "x", many...)}, nil, nil)
	if len(names) != 8 {
		t.Errorf("names %v", names)
	}
}

func TestPlanWantedNamesFollowTheSeating(t *testing.T) {
	// The holder advertises only a name, still unresolved. Eight bogus claimants sort before it, each with
	// one name that resolves to four addresses. Round 0 seats nine entries, so the holder's name is wanted.
	resolved := map[string][]netip.Addr{}
	var ads []Advert
	for i := 0; i < 8; i++ {
		host := fmt.Sprintf("evil%02d.example.org", i)
		resolved[host] = addrs(fmt.Sprintf("198.51.%d.1", i), fmt.Sprintf("198.51.%d.2", i), fmt.Sprintf("198.51.%d.3", i), fmt.Sprintf("198.51.%d.4", i))
		ads = append(ads, ad(fmt.Sprintf("n-a%02d", i), 2, "bogus", host+":1"))
	}
	ads = append(ads, ad("n-z-real", 2, "real", "real.example.org:7782"))
	_, names, _ := Plan(testSelf(), ads, nil, resolved)
	if !slices.Contains(names, "real.example.org") {
		t.Fatalf("the holder's name is not wanted: %v", names)
	}
	// And once it resolves, the same plan seats its first answer in Candidates and in Quiet.
	resolved["real.example.org"] = addrs("203.0.113.1")
	peers, _, _ := Plan(testSelf(), ads, nil, resolved)
	if real := ap("203.0.113.1:7782"); !slices.Contains(peers[0].Candidates, real) || !slices.Contains(peers[0].Quiet, real) {
		t.Errorf("the holder's answer is not seated: %v", peers[0].Candidates)
	}
}

func TestPlanLateEntryOfOneClaimantIsWanted(t *testing.T) {
	// One bogus claimant has eight names of four answers (32 addresses); the holder's eighth entry is a name.
	// Round robin seats it (round 7 holds 16 entries), so it must be wanted.
	resolved := map[string][]netip.Addr{}
	var bogus []string
	for i := 0; i < 8; i++ {
		host := fmt.Sprintf("evil%d.example.org", i)
		resolved[host] = addrs(fmt.Sprintf("198.51.%d.1", i), fmt.Sprintf("198.51.%d.2", i), fmt.Sprintf("198.51.%d.3", i), fmt.Sprintf("198.51.%d.4", i))
		bogus = append(bogus, host+":1")
	}
	var holder []string
	for i := 0; i < 7; i++ {
		holder = append(holder, fmt.Sprintf("10.9.0.%d:1", i))
	}
	holder = append(holder, "late.example.org:1")
	ads := []Advert{ad("n-a", 2, "bogus", bogus...), ad("n-z", 2, "real", holder...)}
	_, names, _ := Plan(testSelf(), ads, nil, resolved)
	if !slices.Contains(names, "late.example.org") {
		t.Fatalf("the late name is not wanted: %v", names)
	}
	resolved["late.example.org"] = addrs("203.0.113.9")
	peers, _, _ := Plan(testSelf(), ads, nil, resolved)
	if !slices.Contains(peers[0].Candidates, ap("203.0.113.9:1")) {
		t.Errorf("round robin does not seat it: %v", peers[0].Candidates)
	}
}

func TestPlanDuplicatesDoNotUseSlots(t *testing.T) {
	// Three claimants list the same ten literals, then a name: only ten slots are used, so the name is wanted.
	var lits []string
	for i := 0; i < 10; i++ {
		lits = append(lits, fmt.Sprintf("10.0.0.%d:1", i))
	}
	lits = append(lits, "late.example.org:1")
	ads := []Advert{ad("a", 2, "x", lits...), ad("b", 2, "x", lits...), ad("c", 2, "x", lits...)}
	peers, names, _ := Plan(testSelf(), ads, nil, nil)
	if !reflect.DeepEqual(names, []string{"late.example.org"}) || len(peers[0].Candidates) != 10 {
		t.Errorf("names %v, %d candidates", names, len(peers[0].Candidates))
	}
}

func TestPlanNoNameSeatedThatIsNotWanted(t *testing.T) {
	// Whatever the shape, a name that contributes a seated address is in names.
	for claimants := 1; claimants <= 12; claimants++ {
		for perClaimant := 1; perClaimant <= 8; perClaimant++ {
			resolved := map[string][]netip.Addr{}
			var ads []Advert
			for i := 0; i < claimants; i++ {
				var cs []string
				for j := 0; j < perClaimant; j++ {
					host := fmt.Sprintf("h%d-%d.example.org", i, j)
					resolved[host] = addrs(fmt.Sprintf("198.51.%d.%d", i, j*4+1), fmt.Sprintf("198.51.%d.%d", i, j*4+2),
						fmt.Sprintf("198.51.%d.%d", i, j*4+3), fmt.Sprintf("198.51.%d.%d", i, j*4+4))
					cs = append(cs, host+":1")
				}
				ads = append(ads, ad(fmt.Sprintf("n%02d", i), 2, "x", cs...))
			}
			peers, names, _ := Plan(testSelf(), ads, nil, resolved)
			wanted := map[string]bool{}
			for _, n := range names {
				wanted[n] = true
			}
			for host, as := range resolved {
				for _, a := range as {
					if slices.Contains(peers[0].Candidates, netip.AddrPortFrom(a, 1)) && !wanted[host] {
						t.Fatalf("%d claimants x %d names: %s is seated but not wanted", claimants, perClaimant, host)
					}
				}
			}
		}
	}
}

func TestPlanUnresolvedNamesHoldASlot(t *testing.T) {
	// 33 claimants with one unresolved name each: the names hold the 32 slots of round 0, so the last is not wanted.
	var ads []Advert
	for i := 0; i < 33; i++ {
		ads = append(ads, ad(fmt.Sprintf("n%02d", i), 2, "x", fmt.Sprintf("h%02d.example.org:1", i)))
	}
	_, names, _ := Plan(testSelf(), ads, nil, nil)
	if len(names) != MaxPeerCandidates || slices.Contains(names, "h32.example.org") || !slices.Contains(names, "h31.example.org") {
		t.Errorf("%d names, last %q", len(names), names[len(names)-1])
	}
}

func TestPlanQuietSkipsAnUnresolvedFirstName(t *testing.T) {
	// The ordinary home case: a dynamic-DNS name first, interface addresses after, and the name is down.
	ads := []Advert{ad("a", 2, "x", "down.example.org:1", "10.0.0.1:1", "10.0.0.2:1")}
	peers, names, _ := Plan(testSelf(), ads, nil, nil)
	p := peers[0]
	if want := []netip.AddrPort{ap("10.0.0.1:1")}; !reflect.DeepEqual(p.Quiet, want) {
		t.Errorf("quiet %v, want the claimant's first usable address", p.Quiet)
	}
	if want := []netip.AddrPort{ap("10.0.0.1:1"), ap("10.0.0.2:1")}; !reflect.DeepEqual(p.Candidates, want) {
		t.Errorf("candidates %v", p.Candidates)
	}
	if !reflect.DeepEqual(names, []string{"down.example.org"}) {
		t.Errorf("names %v", names)
	}
	// Once the name answers, it is the claimant's first address.
	peers, _, _ = Plan(testSelf(), ads, nil, map[string][]netip.Addr{"down.example.org": addrs("203.0.113.1")})
	if want := []netip.AddrPort{ap("203.0.113.1:1")}; !reflect.DeepEqual(peers[0].Quiet, want) {
		t.Errorf("quiet %v", peers[0].Quiet)
	}
}
