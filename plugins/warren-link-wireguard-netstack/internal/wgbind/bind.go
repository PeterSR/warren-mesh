// Package wgbind is the WireGuard link's conn.Bind (wg-link design 5.11): the
// standard bind plus candidate-set endpoints. A peer written "set:<hex>" is
// sent to at every address of its set; WireGuard's own roaming then replaces
// the set by the address that answered. The decisions (which addresses, which
// list, which packets) are in sets.go and take no clock and no socket; this
// file is the thin shell over the inner bind. Wrapping StdNetBind turns off
// wireguard-go's Linux route listener (5.11); the 180 s endpoint reset recovers.
package wgbind

import (
	"net/netip"
	"sync/atomic"

	"golang.zx2c4.com/wireguard/conn"
)

// Bind wraps conn.StdNetBind. The inner bind keeps its sockets (one IPv4 and
// one IPv6 socket on the same port); every ordinary endpoint goes to it.
type Bind struct {
	*conn.StdNetBind
	sets    *Sets
	dropped atomic.Uint64
}

var _ conn.Bind = (*Bind)(nil)

// New returns a bind with no candidate sets.
func New() *Bind {
	return &Bind{StdNetBind: conn.NewStdNetBind().(*conn.StdNetBind), sets: NewSets()}
}

// Sets is the table of candidate sets, for callers that hold plan peers.
func (b *Bind) Sets() *Sets { return b.sets }

// SetCandidates replaces the full and quiet lists of the set named key (lower-case
// hex, as ParseEndpoint folds it). The
// caller (the planner) has already checked the addresses; the bind only
// unmaps, drops invalid, port 0 and duplicate ones, and caps the lists.
func (b *Bind) SetCandidates(key string, full, quiet []netip.AddrPort) {
	b.sets.Set(key, full, quiet)
}

// UseQuiet switches the set named key to its quiet list (true) or back to the
// full one.
func (b *Bind) UseQuiet(key string, quiet bool) { b.sets.UseQuiet(key, quiet) }

// Candidates is the list of the set named key that sends go to now.
func (b *Bind) Candidates(key string) []netip.AddrPort { return b.sets.Targets(key) }

// Dropped counts received packets dropped for a first byte that is not a
// WireGuard message type.
func (b *Bind) Dropped() uint64 { return b.dropped.Load() }

// ParseEndpoint returns a *SetEndpoint for "set:<hex>" and defers anything
// else to the inner bind.
func (b *Bind) ParseEndpoint(s string) (conn.Endpoint, error) {
	name, isSet, err := ParseSetName(s)
	if err != nil {
		return nil, err
	}
	if !isSet {
		return b.StdNetBind.ParseEndpoint(s)
	}
	return &SetEndpoint{sets: b.sets, key: name}, nil
}

// Send sends bufs to every address of a set, and succeeds if any send does.
// Any other endpoint goes to the inner bind.
func (b *Bind) Send(bufs [][]byte, ep conn.Endpoint) error {
	se, ok := ep.(*SetEndpoint)
	if !ok {
		return b.StdNetBind.Send(bufs, ep)
	}
	// Repeating StdNetBind.Send with the same bufs is safe: when it coalesces
	// for GSO it rewrites the same bytes into the same spare capacity.
	return fanOut(b.sets.Targets(se.key), func(a netip.AddrPort) error {
		return b.StdNetBind.Send(bufs, &conn.StdNetEndpoint{AddrPort: a})
	})
}

// Open opens the inner bind and wraps its receive functions with the first
// byte filter. On Linux the inner bind's sockets already carry the empty
// datagram filter when they are bound (guard_linux.go), so there is no window
// in which an empty datagram can be queued; if the filter cannot be attached
// the listen fails and so does Open.
func (b *Bind) Open(port uint16) ([]conn.ReceiveFunc, uint16, error) {
	fns, actual, err := b.StdNetBind.Open(port)
	if err != nil {
		return nil, 0, err
	}
	out := make([]conn.ReceiveFunc, len(fns))
	for i, fn := range fns {
		out[i] = func(packets [][]byte, sizes []int, eps []conn.Endpoint) (int, error) {
			for {
				n, err := fn(packets, sizes, eps)
				kept, dropped := filterBatch(packets, sizes, n)
				if dropped > 0 {
					b.dropped.Add(uint64(dropped))
				}
				// Dropped packets keep their slots, with size 0. A batch of
				// only dropped packets reads again, so the device is not woken
				// for nothing.
				if kept > 0 || err != nil {
					return n, err
				}
			}
		}
	}
	return out, actual, nil
}

// SetEndpoint is the endpoint of a candidate set. Until WireGuard learns a
// real address from an authenticated packet it is what the peer's endpoint
// is, and the UAPI shows it as "set:<hex>".
type SetEndpoint struct {
	sets *Sets
	key  string
}

func (e *SetEndpoint) ClearSrc()           {}
func (e *SetEndpoint) SrcToString() string { return "" }
func (e *SetEndpoint) SrcIP() netip.Addr   { return netip.Addr{} }

// DstToString is the endpoint's own text.
func (e *SetEndpoint) DstToString() string { return SetPrefix + e.key }

// DstToBytes is the first address's bytes. WireGuard hashes the endpoint
// into a cookie only for received packets, whose endpoints are never sets;
// this is for completeness.
func (e *SetEndpoint) DstToBytes() []byte {
	if a := e.sets.Targets(e.key); len(a) > 0 {
		b, _ := a[0].MarshalBinary()
		return b
	}
	return nil
}

// DstIP is the first address's IP.
func (e *SetEndpoint) DstIP() netip.Addr {
	if a := e.sets.Targets(e.key); len(a) > 0 {
		return a[0].Addr()
	}
	return netip.Addr{}
}
