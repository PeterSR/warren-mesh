package wglink

import (
	"net/netip"
	"path"
	"slices"
	"strconv"
)

// MaxLocalCandidates is the cap on the candidates of one advert.
const MaxLocalCandidates = MaxCandidates

// IfAddr is one address of an interface.
type IfAddr struct {
	Addr      netip.Addr
	Temporary bool // an IPv6 privacy address
}

// Iface is what the selection needs to know about an interface; the shell
// fills it from net.Interfaces and, on Linux, netlink.
type Iface struct {
	Name         string
	Up           bool
	Loopback     bool
	PointToPoint bool
	Addrs        []IfAddr
}

var skipNames = []string{"docker*", "br-*", "veth*", "virbr*", "tailscale*", "utun*", "wg*", "wrn*", "zt*"}

var (
	cgnat  = netip.MustParsePrefix("100.64.0.0/10")
	global = netip.MustParsePrefix("2000::/3")
	ula    = netip.MustParsePrefix("fc00::/7")
)

func skippedName(name string) bool {
	for _, p := range skipNames {
		if ok, _ := path.Match(p, name); ok {
			return true
		}
	}
	return false
}

// dedupeKey is what two candidate strings must share to be one: an IP literal
// is compared as the netip.AddrPort it names (so a non-canonical IPv6 spelling
// equals the canonical one), a name as its lower-case host and port.
func dedupeKey(addr string) string {
	hp, err := splitHostPort(addr)
	switch {
	case err != nil:
		return addr
	case hp.ip.IsValid():
		return netip.AddrPortFrom(hp.ip.WithZone("").Unmap(), hp.port).String()
	}
	return hp.host + ":" + strconv.Itoa(int(hp.port))
}

// LocalCandidates is the candidate list a node advertises: the config
// endpoints first, in config order, then, if auto is set, one IPv6 address
// per interface (the lowest global one that is not temporary), then the IPv4
// addresses, each group by address, at most MaxLocalCandidates in all, every
// local one with port. Interfaces that are down, loopback, point-to-point or
// virtual by name are left out, as are link-local, loopback, shared
// (100.64.0.0/10) and non-global IPv6 addresses.
func LocalCandidates(endpoints []string, auto bool, ifs []Iface, port uint16) []Candidate {
	var out []Candidate
	seen := map[string]bool{}
	push := func(addr, kind string) {
		k := dedupeKey(addr)
		if len(out) < MaxLocalCandidates && !seen[k] {
			seen[k] = true
			out = append(out, Candidate{Addr: addr, Kind: kind})
		}
	}
	for _, e := range endpoints {
		push(e, KindConfig)
	}
	if !auto {
		return out
	}
	var v6, v4 []netip.Addr
	for _, ifc := range ifs {
		if !ifc.Up || ifc.Loopback || ifc.PointToPoint || skippedName(ifc.Name) {
			continue
		}
		var best netip.Addr
		for _, ia := range ifc.Addrs {
			a := ia.Addr.WithZone("").Unmap()
			if !a.IsValid() || a.IsUnspecified() || a.IsLoopback() || a.IsMulticast() || a.IsLinkLocalUnicast() {
				continue
			}
			if a.Is4() {
				if !cgnat.Contains(a) {
					v4 = append(v4, a)
				}
				continue
			}
			if ia.Temporary || !(global.Contains(a) || ula.Contains(a)) {
				continue
			}
			if !best.IsValid() || a.Less(best) {
				best = a
			}
		}
		if best.IsValid() {
			v6 = append(v6, best)
		}
	}
	for _, group := range [][]netip.Addr{v6, v4} {
		slices.SortFunc(group, netip.Addr.Compare)
		for _, a := range slices.Compact(group) {
			push(netip.AddrPortFrom(a, port).String(), KindLocal)
		}
	}
	return out
}
