package wgbind

import (
	"errors"
	"net/netip"
	"strings"
	"sync"

	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wglink"
)

// SetPrefix starts the endpoint string that names a candidate set.
const SetPrefix = "set:"

// MaxKeyHex is the longest set name: a WireGuard public key in hex.
const MaxKeyHex = 64

// ErrNoCandidates is the error of a send to a set with nothing in it.
var ErrNoCandidates = errors.New("wgbind: candidate set is empty")

// ParseSetName returns the normalised (lower-case hex) name in "set:<hex>"
// and whether s was a set endpoint at all. A set endpoint with a bad name
// returns an error.
func ParseSetName(s string) (name string, isSet bool, err error) {
	h, ok := strings.CutPrefix(s, SetPrefix)
	if !ok {
		return "", false, nil
	}
	if h == "" || len(h) > MaxKeyHex {
		return "", true, errors.New("wgbind: bad candidate set name " + s)
	}
	for i := 0; i < len(h); i++ {
		c := h[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F') {
			return "", true, errors.New("wgbind: bad candidate set name " + s)
		}
	}
	return strings.ToLower(h), true, nil
}

// set is one immutable candidate set. A replacement swaps the pointer, so a
// reader holding a set never sees it change.
type set struct {
	full, quiet []netip.AddrPort
	useQuiet    bool
}

func (s *set) active() []netip.AddrPort {
	if s.useQuiet {
		return s.quiet
	}
	return s.full
}

// Sets is the table of candidate sets by peer key. It is pure state: no
// socket, no clock. Safe for concurrent use.
type Sets struct {
	mu sync.RWMutex
	m  map[string]*set
}

// NewSets returns an empty table.
func NewSets() *Sets { return &Sets{m: map[string]*set{}} }

// clean copies addrs, unmapping IPv4-in-IPv6, dropping invalid and duplicate
// addresses, and capping the list at wglink.MaxPeerCandidates.
func clean(addrs []netip.AddrPort) []netip.AddrPort {
	out := make([]netip.AddrPort, 0, min(len(addrs), wglink.MaxPeerCandidates))
	for _, a := range addrs {
		if !a.IsValid() {
			continue
		}
		a = netip.AddrPortFrom(a.Addr().Unmap(), a.Port())
		dup := false
		for _, o := range out {
			if o == a {
				dup = true
				break
			}
		}
		if dup {
			continue
		}
		if len(out) == wglink.MaxPeerCandidates {
			break
		}
		out = append(out, a)
	}
	return out
}

// Set replaces the full and quiet lists of the set named key (lower-case
// hex). Which list is in use is kept across the replacement.
func (s *Sets) Set(key string, full, quiet []netip.AddrPort) {
	n := &set{full: clean(full), quiet: clean(quiet)}
	s.mu.Lock()
	defer s.mu.Unlock()
	if old := s.m[key]; old != nil {
		n.useQuiet = old.useQuiet
	}
	s.m[key] = n
}

// SetPeer is Set for a peer of the plan.
func (s *Sets) SetPeer(p wglink.Peer) { s.Set(p.Key, p.Candidates, p.Quiet) }

// UseQuiet picks the list Targets returns for key. It does nothing for a key
// with no set.
func (s *Sets) UseQuiet(key string, quiet bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	old := s.m[key]
	if old == nil || old.useQuiet == quiet {
		return
	}
	n := *old
	n.useQuiet = quiet
	s.m[key] = &n
}

// Delete forgets the set named key.
func (s *Sets) Delete(key string) {
	s.mu.Lock()
	delete(s.m, key)
	s.mu.Unlock()
}

// Targets is the list in use for key: the quiet one after UseQuiet(key,
// true), else the full one. The slice is never modified; callers must not
// modify it either.
func (s *Sets) Targets(key string) []netip.AddrPort {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if c := s.m[key]; c != nil {
		return c.active()
	}
	return nil
}

// fanOut calls send for every target and succeeds if any call does. With no
// targets it fails with ErrNoCandidates; with every send failing it returns
// the first error. Every target is tried even after a success or a failure.
func fanOut(targets []netip.AddrPort, send func(netip.AddrPort) error) error {
	if len(targets) == 0 {
		return ErrNoCandidates
	}
	var sent bool
	var first error
	for _, t := range targets {
		if err := send(t); err == nil {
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

// IsWireGuardType reports whether b is the first byte of a WireGuard
// message: 1 initiation, 2 response, 3 cookie reply, 4 transport. Other
// first bytes are reserved for v2 probes on the same port.
func IsWireGuardType(b byte) bool { return b >= 1 && b <= 4 }

// filterBatch compacts the first n received packets in place, keeping those
// that are WireGuard messages, and returns how many it kept and dropped. The
// buffers of dropped packets move behind the kept ones, so every buffer of
// the batch stays distinct for the next read.
func filterBatch[E any](packets [][]byte, sizes []int, eps []E, n int) (kept, dropped int) {
	for i := 0; i < n; i++ {
		if sizes[i] < 1 || !IsWireGuardType(packets[i][0]) {
			dropped++
			continue
		}
		if kept != i {
			packets[kept], packets[i] = packets[i], packets[kept]
			sizes[kept], sizes[i] = sizes[i], sizes[kept]
			eps[kept], eps[i] = eps[i], eps[kept]
		}
		kept++
	}
	return kept, dropped
}
