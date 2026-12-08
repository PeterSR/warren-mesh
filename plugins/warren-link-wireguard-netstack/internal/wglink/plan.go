package wglink

import (
	"fmt"
	"net/netip"
	"slices"
	"sort"
)

// tunnelAddr is TunnelAddr, a variable so a test can force a collision.
var tunnelAddr = TunnelAddr

// Caps of the plan.
const (
	MaxPeers          = 1024 // Warren's route cap
	MaxPeerCandidates = 32
)

// Peer is one WireGuard peer of the plan.
type Peer struct {
	Key        string           // hex
	Claimants  []string         // node keys, sorted
	Contested  bool             // claimed by more than one node key
	Name       string           // display hint; empty when contested
	Addr       netip.Addr       // tunnel address
	Candidates []netip.AddrPort // resolved, ordered, capped at MaxPeerCandidates
	Quiet      []netip.AddrPort // the reduced set: the learned endpoint and each claimant's first address
}

// claim is one node's advert of a key.
type claim struct {
	node, name string
	cands      []Candidate
}

// entry is one slot-sized item of a claimant's list: an address (a literal,
// or one answer of a name), or the placeholder of a name with no answer yet.
type entry struct {
	ap      netip.AddrPort
	name    string // the DNS name it came from, empty for a literal
	pending bool   // a name with no answer: it holds one slot until it has
}

// seat is the one walk behind a peer's Candidates, its Quiet set and the names
// that are wanted, so what is wanted and what would be seated cannot drift
// apart. Each claimant's candidates become a list of entries (a name standing
// for its answers in place, or for one placeholder slot while it has none), and
// round r takes each claimant's r-th entry, until MaxPeerCandidates slots are
// used. The learned endpoint, if any, is the first slot. A name is wanted when
// one of its entries is reached before the slots run out, in the order reached.
func seat(cs []claim, learned netip.AddrPort, resolved map[string][]netip.Addr) (cands, quiet []netip.AddrPort, names []string) {
	lists := make([][]entry, len(cs))
	maxLen := 0
	for i, c := range cs {
		for _, cand := range c.cands {
			hp, err := splitHostPort(cand.Addr)
			if err != nil {
				continue
			}
			if hp.ip.IsValid() {
				lists[i] = append(lists[i], entry{ap: netip.AddrPortFrom(hp.ip.Unmap(), hp.port)})
				continue
			}
			answers := resolved[hp.host]
			if len(answers) == 0 {
				lists[i] = append(lists[i], entry{name: hp.host, pending: true})
			}
			for _, a := range answers {
				lists[i] = append(lists[i], entry{ap: netip.AddrPortFrom(a.Unmap(), hp.port), name: hp.host})
			}
		}
		maxLen = max(maxLen, len(lists[i]))
	}
	seen := map[netip.AddrPort]bool{}
	slots := 0
	if learned.IsValid() {
		seen[learned] = true
		cands, quiet, slots = append(cands, learned), append(quiet, learned), 1
	}
walk:
	for round := 0; round < maxLen; round++ {
		for _, list := range lists {
			if round >= len(list) {
				continue
			}
			if slots >= MaxPeerCandidates {
				break walk
			}
			e := list[round]
			if e.name != "" && !slices.Contains(names, e.name) {
				names = append(names, e.name)
			}
			if e.pending {
				slots++
			} else if !seen[e.ap] {
				seen[e.ap] = true
				cands = append(cands, e.ap)
				slots++
			}
		}
	}
	// The first address of each claimant, even when another claimant already
	// listed it, stands for it in the quiet set if it was seated.
	for _, list := range lists {
		for _, e := range list {
			if e.pending {
				continue
			}
			if seen[e.ap] && !slices.Contains(quiet, e.ap) {
				quiet = append(quiet, e.ap)
			}
			break
		}
	}
	return cands, quiet, names
}

// Plan turns the adverts into the peers this node should have. It is a pure
// function: names are resolved outside it, and it takes the resolver's cache
// as a map keyed by lower-case host (a name not in it contributes nothing yet).
// names is the DNS names of the kept peers' adverts that the walk of seat
// reaches before a peer's slots run out (an unresolved name holds one slot), without
// duplicates, in priority order: every kept peer's first name,
// then every second name, and so on, in peer order. It is the only input the
// resolver's Want should get: it is what is wanted, held names included, so
// held answers are refreshed, names of peers left out are never looked up, and
// the resolver's cut to MaxNames takes no more from one peer than another (a
// contested key is one peer, so its holder gets less).
// notes are messages for the log, in a fixed order.
//
// Self's own advert and any advert that carries self's key are skipped. A key
// claimed by several node keys is contested: it keeps every claimant, the
// learned endpoint first and then the claimants' addresses round robin, one
// address per claimant per round (a name is expanded into its answers first). At
// most MaxPeers peers are kept, uncontested keys first, so a contested key
// never pushes out an uncontested one. A peer whose tunnel address equals this
// node's or that of an earlier peer is left out, with a note.
func Plan(self Self, ads []Advert, learned map[string]netip.AddrPort, resolved map[string][]netip.Addr) (peers []Peer, names []string, notes []string) {
	byKey := map[string][]claim{}
	for _, ad := range ads {
		if ad.Node == self.Node || ad.Key == self.Key || !ValidKey(ad.Key) {
			continue
		}
		byKey[ad.Key] = append(byKey[ad.Key], claim{ad.Node, ad.Name, ad.Candidates})
	}
	var plain, contested []string
	for k, cs := range byKey {
		slices.SortStableFunc(cs, func(a, b claim) int {
			if a.node != b.node {
				return cmpString(a.node, b.node)
			}
			return 0
		})
		// A node that published twice counts once, by its first advert.
		cs = slices.CompactFunc(cs, func(a, b claim) bool { return a.node == b.node })
		byKey[k] = cs
		if len(cs) > 1 {
			contested = append(contested, k)
		} else {
			plain = append(plain, k)
		}
	}
	sort.Strings(plain)
	sort.Strings(contested)
	for _, k := range contested {
		notes = append(notes, fmt.Sprintf("key %s claimed by %d members", k, len(byKey[k])))
	}
	order := append(plain, contested...)
	if len(order) > MaxPeers {
		notes = append(notes, fmt.Sprintf("%d keys over the %d peer cap are left out", len(order)-MaxPeers, MaxPeers))
		order = order[:MaxPeers]
	}

	var perPeer [][]string
	taken := map[netip.Addr]string{}
	if a := self.Addr(); a.IsValid() {
		taken[a] = "this node"
	}
	for _, k := range order {
		cs := byKey[k]
		pub, _ := DecodeKey(k)
		p := Peer{Key: k, Contested: len(cs) > 1, Addr: tunnelAddr(self.Prefix, pub)}
		if who, dup := taken[p.Addr]; dup {
			notes = append(notes, fmt.Sprintf("key %s has the tunnel address of %s and is left out", k, who))
			continue
		}
		taken[p.Addr] = "key " + k
		for _, c := range cs {
			p.Claimants = append(p.Claimants, c.node)
		}
		if !p.Contested {
			p.Name = cs[0].name
		}
		cands, quiet, pnames := seat(cs, learned[k], resolved)
		p.Candidates, p.Quiet = cands, quiet
		peers = append(peers, p)
		perPeer = append(perPeer, pnames)
	}
	// Priority order: every kept peer's first name, then every second name,
	// and so on, so no peer gets more of the resolver's room than another.
	have := map[string]bool{}
	for rank := 0; ; rank++ {
		more := false
		for _, pn := range perPeer {
			if rank >= len(pn) {
				continue
			}
			more = true
			if !have[pn[rank]] {
				have[pn[rank]] = true
				names = append(names, pn[rank])
			}
		}
		if !more {
			break
		}
	}
	return peers, names, notes
}

func cmpString(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}
