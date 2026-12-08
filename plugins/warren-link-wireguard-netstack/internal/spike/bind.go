// Package spike is the WG-5 risk spike: two wireguard-go devices over the
// gVisor netstack and a minimal candidate-set endpoint. It exists so the
// gVisor gate has a program that links and runs the pinned versions before any
// plugin code is written; WG-8 replaces the bind with the real one.
package spike

import (
	"encoding/hex"
	"errors"
	"net/netip"
	"strings"
	"sync"

	"golang.zx2c4.com/wireguard/conn"
)

// SetPrefix starts the endpoint string that names a candidate set.
const SetPrefix = "set:"

// Bind is wireguard-go's StdNetBind with one addition: an endpoint written
// "set:<hex>" sends every packet to each address of the set registered under
// that key. Everything else, receiving included, is the inner bind's, so
// WireGuard's own roaming replaces the set by the address that answered.
type Bind struct {
	*conn.StdNetBind

	mu   sync.Mutex
	sets map[string][]netip.AddrPort
}

// NewBind returns a bind with no candidate sets.
func NewBind() *Bind {
	return &Bind{StdNetBind: conn.NewStdNetBind().(*conn.StdNetBind), sets: map[string][]netip.AddrPort{}}
}

// SetCandidates replaces the addresses of the set named key (lower-case hex).
func (b *Bind) SetCandidates(key string, addrs []netip.AddrPort) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.sets[key] = append([]netip.AddrPort(nil), addrs...)
}

func (b *Bind) candidates(key string) []netip.AddrPort {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sets[key]
}

// ParseEndpoint returns a *SetEndpoint for "set:<hex>" and defers anything
// else to the inner bind.
func (b *Bind) ParseEndpoint(s string) (conn.Endpoint, error) {
	h, ok := strings.CutPrefix(s, SetPrefix)
	if !ok {
		return b.StdNetBind.ParseEndpoint(s)
	}
	if _, err := hex.DecodeString(h); err != nil || h == "" {
		return nil, errors.New("spike: bad candidate set name " + s)
	}
	return &SetEndpoint{bind: b, key: h}, nil
}

// Send sends bufs to every candidate of a set, and succeeds if any send does.
func (b *Bind) Send(bufs [][]byte, ep conn.Endpoint) error {
	se, ok := ep.(*SetEndpoint)
	if !ok {
		return b.StdNetBind.Send(bufs, ep)
	}
	addrs := b.candidates(se.key)
	if len(addrs) == 0 {
		return errors.New("spike: candidate set is empty")
	}
	var sent bool
	var first error
	for _, a := range addrs {
		inner, err := b.StdNetBind.ParseEndpoint(a.String())
		if err == nil {
			err = b.StdNetBind.Send(bufs, inner)
		}
		if err == nil {
			sent = true
		} else if first == nil {
			first = err
		}
	}
	if sent {
		return nil
	}
	return first
}

// SetEndpoint is the endpoint of a candidate set.
type SetEndpoint struct {
	bind *Bind
	key  string
}

func (e *SetEndpoint) ClearSrc()           {}
func (e *SetEndpoint) SrcToString() string { return "" }
func (e *SetEndpoint) SrcIP() netip.Addr   { return netip.Addr{} }

// DstToString is the endpoint's own text, as a UAPI read shows it.
func (e *SetEndpoint) DstToString() string { return SetPrefix + e.key }

// DstToBytes is the first candidate's address, which WireGuard hashes into
// the cookie of a handshake.
func (e *SetEndpoint) DstToBytes() []byte {
	if a := e.bind.candidates(e.key); len(a) > 0 {
		b, _ := a[0].MarshalBinary()
		return b
	}
	return nil
}

// DstIP is the first candidate's address.
func (e *SetEndpoint) DstIP() netip.Addr {
	if a := e.bind.candidates(e.key); len(a) > 0 {
		return a[0].Addr()
	}
	return netip.Addr{}
}
