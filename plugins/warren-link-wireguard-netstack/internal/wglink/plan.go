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
	Quiet      []netip.AddrPort // the reduced set
}

// Plan turns the adverts into the peers this node should have. It is a pure
// function: names are resolved outside it, and it takes the resolver's cache
// as a map keyed by lower-case host (a name not in it contributes nothing yet).
// names is every DNS name of the kept peers' adverts, sorted and without
// duplicates, and is the only input the resolver's Want should get: it is what
// is wanted, held names included, so held answers are refreshed and names of
// peers left out are never looked up. notes are messages for the log, in a
// fixed order.
//
// Self's own advert and any advert that carries self's key are skipped. A key
// claimed by several node keys is contested: it keeps every claimant, the
// learned endpoint first and then the claimants' candidates round robin. At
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

	need := map[string]bool{}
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
		local := map[string]bool{}
		seen := map[netip.AddrPort]bool{}
		add := func(ap netip.AddrPort) bool {
			if seen[ap] || len(p.Candidates) >= MaxPeerCandidates {
				return false
			}
			seen[ap] = true
			p.Candidates = append(p.Candidates, ap)
			return true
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
		// Round robin: round r takes each claimant's r-th candidate.
		firstDone := make([]bool, len(cs))
		for round := 0; ; round++ {
			more := false
			for i, c := range cs {
				if round >= len(c.cands) {
					continue
				}
				more = true
				hp, err := splitHostPort(c.cands[round].Addr)
				if err != nil {
					continue
				}
				var aps []netip.AddrPort
				if hp.ip.IsValid() {
					aps = []netip.AddrPort{netip.AddrPortFrom(hp.ip.Unmap(), hp.port)}
				} else {
					local[hp.host] = true
					for _, a := range resolved[hp.host] {
						aps = append(aps, netip.AddrPortFrom(a.Unmap(), hp.port))
					}
				}
				for _, ap := range aps {
					add(ap)
					// The claimant's first address, even when another claimant
					// already listed it, stands for it in the quiet set.
					if !firstDone[i] {
						firstDone[i] = true
						if seen[ap] && !slices.Contains(p.Quiet, ap) {
							p.Quiet = append(p.Quiet, ap)
						}
					}
				}
			}
			if !more {
				break
			}
		}
		peers = append(peers, p)
		for h := range local {
			need[h] = true
		}
	}
	for h := range need {
		names = append(names, h)
	}
	sort.Strings(names)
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
