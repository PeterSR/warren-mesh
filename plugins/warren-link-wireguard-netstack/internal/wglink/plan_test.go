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

func TestPlanMissingAndResolved(t *testing.T) {
	ads := []Advert{
		ad("a", 2, "x", "b.example.org:7", "10.0.0.1:1", "A.example.org:8"),
		ad("b", 3, "y", "a.example.org:9", "dead.example.org:1"),
	}
	resolved := map[string][]netip.Addr{
		"a.example.org":    {netip.MustParseAddr("203.0.113.1"), netip.MustParseAddr("::ffff:203.0.113.2")},
		"dead.example.org": {},
	}
	peers, missing, _ := Plan(testSelf(), ads, nil, resolved)
	if want := []string{"b.example.org"}; !reflect.DeepEqual(missing, want) {
		t.Errorf("missing %v", missing)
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
	_, missing, _ = Plan(testSelf(), ads, nil, nil)
	if want := []string{"a.example.org", "b.example.org", "dead.example.org"}; !reflect.DeepEqual(missing, want) {
		t.Errorf("missing without a cache %v", missing)
	}
}

func TestPlanMissingOnlyForKeptPeers(t *testing.T) {
	var ads []Advert
	for i := 0; i < MaxPeers; i++ {
		ads = append(ads, ad(fmt.Sprintf("n%d", i), 10+i, "x", "10.0.0.1:1"))
	}
	ads = append(ads, ad("late", 5000, "x", "left-out.example.org:1"))
	_, missing, _ := Plan(testSelf(), ads, nil, nil)
	if len(missing) != 0 {
		t.Errorf("missing %v", missing)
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
	peers, missing, _ := Plan(testSelf(), []Advert{ad("a", 2, "x", big...)}, nil, resolved)
	if len(missing) != 0 || len(peers[0].Candidates) != MaxPeerCandidates {
		t.Errorf("%d candidates, missing %v", len(peers[0].Candidates), missing)
	}
}

func TestNames(t *testing.T) {
	ads := []Advert{ad("a", 2, "x", "B.example.org:1", "10.0.0.1:1", "a.example.org:2"), ad("b", 3, "y", "b.example.org:3")}
	if want := []string{"a.example.org", "b.example.org"}; !reflect.DeepEqual(Names(ads), want) {
		t.Errorf("names %v", Names(ads))
	}
}
