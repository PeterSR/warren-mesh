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

// Plan turns the adverts into the peers this node should have. It is a pure
// function: names are resolved outside it, and it takes the resolver's cache
// as a map keyed by lower-case host (a name not in it contributes nothing yet).
// names is the DNS names of the kept peers' adverts that could still fill a
// slot, without duplicates, in priority order: every kept peer's first name,
// then every second name, and so on, in peer order. It is the only input the
// resolver's Want should get: it is what is wanted, held names included, so
// held answers are refreshed, names of peers left out are never looked up, and
// the resolver's cut to MaxNames takes no more from one member than another.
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
	type claim struct {
		node, name string
		cands      []Candidate
	}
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
		var pnames []string // this peer's DNS names in priority order
		seen := map[netip.AddrPort]bool{}
		add := func(ap netip.AddrPort) {
			if seen[ap] || len(p.Candidates) >= MaxPeerCandidates {
				return
			}
			seen[ap] = true
			p.Candidates = append(p.Candidates, ap)
		}
		if l, ok := learned[k]; ok && l.IsValid() {
			add(l)
			p.Quiet = append(p.Quiet, l)
		}
		for _, c := range cs {
			p.Claimants = append(p.Claimants, c.node)
		}
		if !p.Contested {
			p.Name = cs[0].name
		}
		// Each claimant's candidates become a list of addresses first, a name
		// standing for its answers in place, so that one claimant cannot take
		// more than one slot a round with a name that answers with several.
		lists := make([][]netip.AddrPort, len(cs))
		potential, maxLen := 0, 0
		for i, c := range cs {
			maxLen = max(maxLen, len(c.cands))
			for _, cand := range c.cands {
				hp, err := splitHostPort(cand.Addr)
				if err != nil {
					continue
				}
				if hp.ip.IsValid() {
					lists[i] = append(lists[i], netip.AddrPortFrom(hp.ip.Unmap(), hp.port))
					continue
				}
				for _, a := range resolved[hp.host] {
					lists[i] = append(lists[i], netip.AddrPortFrom(a.Unmap(), hp.port))
				}
			}
		}
		// A name is wanted while the peer's slots could still be filled by it,
		// walking the candidates round by round as the claimants list them; an
		// unresolved name counts as one slot.
		for round := 0; round < maxLen; round++ {
			for _, c := range cs {
				if round >= len(c.cands) || potential >= MaxPeerCandidates {
					continue
				}
				hp, err := splitHostPort(c.cands[round].Addr)
				if err != nil {
					continue
				}
				if hp.ip.IsValid() {
					potential++
					continue
				}
				if !slices.Contains(pnames, hp.host) {
					pnames = append(pnames, hp.host)
				}
				potential += max(1, len(resolved[hp.host]))
			}
		}
		// Round robin: round r takes each claimant's r-th address.
		for round := 0; ; round++ {
			more := false
			for i := range cs {
				if round >= len(lists[i]) {
					continue
				}
				more = true
				ap := lists[i][round]
				add(ap)
				// The claimant's first address, even when another claimant
				// already listed it, stands for it in the quiet set.
				if round == 0 && seen[ap] && !slices.Contains(p.Quiet, ap) {
					p.Quiet = append(p.Quiet, ap)
				}
			}
			if !more {
				break
			}
		}
		peers = append(peers, p)
		perPeer = append(perPeer, pnames)
	}
	// Priority order: every kept peer's first name, then every second name,
	// and so on, so no member gets more of the resolver's room than another.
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
