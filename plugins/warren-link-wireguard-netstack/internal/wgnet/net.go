// Package wgnet is the WireGuard link's channels (wg-link design 5.12): the
// link.Network that dials a peer's Warren port inside the private stack, and
// the listener that hands accepted connections to Warren. Which peers exist is
// told by a PeerTable; the stack is the netstack of the device.
package wgnet

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wglink"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/joined"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/link/tcplink"
	"golang.zx2c4.com/wireguard/tun/netstack"
)

// Limits of connections accepted but not yet handed to Warren: the same as
// the tcp link's, counted per peer key.
const (
	MaxPending    = tcplink.MaxPending
	MaxPendingKey = tcplink.MaxPendingPerHost
)

// PeerTable maps peer keys to tunnel addresses and back. It is safe for
// concurrent use; the run loop replaces it as a whole.
type PeerTable struct {
	mu     sync.RWMutex
	byKey  map[string]netip.Addr
	byAddr map[netip.Addr]string
}

// NewPeerTable returns an empty table.
func NewPeerTable() *PeerTable {
	return &PeerTable{byKey: map[string]netip.Addr{}, byAddr: map[netip.Addr]string{}}
}

// Replace sets the table to peers (key -> tunnel address).
//
// Two peers with one tunnel address cannot be told apart by their source.
// wireguard-go gives an address to the peer written last, and the run never
// writes a peer whose address another peer holds (Manager.Apply), so this does
// not happen in practice. Should it, the table follows the same rule as the
// manager: the incumbent, the key that held the address in the table before,
// keeps it while it is still among peers with that address, and otherwise the
// lowest key does. Either way the answer never depends on map order, and the
// other peer is left out of the table.
func (t *PeerTable) Replace(peers map[string]netip.Addr) {
	t.mu.RLock()
	old := t.byAddr
	t.mu.RUnlock()
	byAddr := make(map[netip.Addr]string, len(peers))
	for k, a := range peers {
		if inc, ok := old[a]; ok && peers[inc] == a {
			byAddr[a] = inc
			continue
		}
		if held, dup := byAddr[a]; !dup || k < held {
			byAddr[a] = k
		}
	}
	byKey := make(map[string]netip.Addr, len(byAddr))
	for a, k := range byAddr {
		byKey[k] = a
	}
	t.mu.Lock()
	t.byKey, t.byAddr = byKey, byAddr
	t.mu.Unlock()
}

// Addr is the tunnel address of a peer key.
func (t *PeerTable) Addr(key string) (netip.Addr, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	a, ok := t.byKey[key]
	return a, ok
}

// Key is the peer key of a tunnel address. WireGuard's AllowedIPs make the
// source address of a connection authentic.
func (t *PeerTable) Key(a netip.Addr) (string, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	k, ok := t.byAddr[a]
	return k, ok
}

// Limiter counts connections waiting to be handed to Warren.
type Limiter struct {
	mu      sync.Mutex
	pending int
	perKey  map[string]int
}

// NewLimiter returns an empty limiter.
func NewLimiter() *Limiter { return &Limiter{perKey: map[string]int{}} }

// Take counts one connection from key. It returns the release, or false when
// a limit is reached.
func (l *Limiter) Take(key string) (func(), bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.pending >= MaxPending || l.perKey[key] >= MaxPendingKey {
		return nil, false
	}
	l.pending++
	l.perKey[key]++
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.pending--
			if l.perKey[key]--; l.perKey[key] == 0 {
				delete(l.perKey, key)
			}
		})
	}, true
}

// Registry holds the channels open per peer, so they can be closed when the
// peer goes.
type Registry struct {
	mu    sync.Mutex
	conns map[string]map[*own.Conn]struct{}
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry { return &Registry{conns: map[string]map[*own.Conn]struct{}{}} }

// Add registers c under key until it closes.
func (r *Registry) Add(key string, c *own.Conn) {
	r.mu.Lock()
	if r.conns[key] == nil {
		r.conns[key] = map[*own.Conn]struct{}{}
	}
	r.conns[key][c] = struct{}{}
	r.mu.Unlock()
	c.OnClose(func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		delete(r.conns[key], c)
		if len(r.conns[key]) == 0 {
			delete(r.conns, key)
		}
	})
}

// Interrupt wakes and aborts every channel of key. The owners close them.
func (r *Registry) Interrupt(key string) {
	r.mu.Lock()
	var cs []*own.Conn
	for c := range r.conns[key] {
		cs = append(cs, c)
	}
	r.mu.Unlock()
	for _, c := range cs {
		c.Interrupt()
	}
}

// Count is how many channels of key are open.
func (r *Registry) Count(key string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.conns[key])
}

// Net is the link's network over the private stack.
type Net struct {
	Stack  *netstack.Net
	Peers  *PeerTable
	Chans  *Registry
	Limits *Limiter

	wg sync.WaitGroup // the goroutines handing connections to Warren

	// Trace and beforeAdd are test hooks. Trace is told "handoff-ended" as a
	// handoff finishes, still counted by Wait; beforeAdd runs after a peer was
	// looked up and before its channel is added to the registry.
	Trace     func(string)
	beforeAdd func()
	// midRemoval runs inside ReplacePeers, between its two steps.
	midRemoval func()
	// Sleep waits d, or until done is closed, and reports whether d passed.
	// It is the accept loop's backoff; nil means real time and the run sets
	// its own clock.
	Sleep func(d time.Duration, done <-chan struct{}) bool
	// DialFailed is called with the key of a peer a dial to failed.
	DialFailed func(key string)
}

// New returns a Net over stack.
func New(stack *netstack.Net, dialFailed func(key string)) *Net {
	return &Net{Stack: stack, Peers: NewPeerTable(), Chans: NewRegistry(), Limits: NewLimiter(), DialFailed: dialFailed}
}

func realSleep(d time.Duration, done <-chan struct{}) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-done:
		return false
	}
}

// ReplacePeers sets the peer table to known and then interrupts the channels
// of the removed keys (empty when peers were only added), in that order:
// recheck is correct only because of it. A channel added before the interrupt
// is closed by the interrupt; one added after it finds its peer gone from the
// table. Every removal goes through here, the run's shutdown included.
func (n *Net) ReplacePeers(known map[string]netip.Addr, removed []string) {
	n.Peers.Replace(known)
	if n.midRemoval != nil {
		n.midRemoval()
	}
	for _, k := range removed {
		n.Chans.Interrupt(k)
	}
}

// Dial opens a channel to a route address. An address that is not a route
// address, or a key that is not a peer, fails at once. link.Network says the
// returned connection is the caller's; it is an *own.Conn so that the peer's
// removal can still interrupt it.
func (n *Net) Dial(ctx context.Context, address string) (net.Conn, error) {
	key, ok := wglink.ParseRouteAddress(address)
	if !ok {
		return nil, errors.New("not a wireguard-netstack address")
	}
	addr, ok := n.Peers.Addr(key)
	if !ok {
		return nil, errors.New("no such peer")
	}
	c, err := n.Stack.DialContextTCPAddrPort(ctx, netip.AddrPortFrom(addr, wglink.InnerPort))
	if err != nil {
		// A dial that was cancelled says nothing about the peer.
		if n.DialFailed != nil && !errors.Is(err, context.Canceled) {
			n.DialFailed(key)
		}
		return nil, err
	}
	oc := own.Wrap(c)
	if n.beforeAdd != nil {
		n.beforeAdd()
	}
	n.Chans.Add(key, oc)
	n.recheck(key, oc)
	return oc, nil
}

// recheck closes a channel added to the registry for a peer that went in the
// meantime. The peer's removal replaces the table first and interrupts its
// channels after, so a channel added before the interrupt is closed by it, and
// one added after it sees the peer gone here. ReplacePeers owns that order.
func (n *Net) recheck(key string, oc *own.Conn) {
	if _, ok := n.Peers.Addr(key); !ok {
		oc.Interrupt()
	}
}

// Poke opens one connection to the peer and drops it, to start a handshake
// when keepalive is off.
func (n *Net) Poke(ctx context.Context, key string, wait time.Duration) {
	addr, ok := n.Peers.Addr(key)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	if c, err := n.Stack.DialContextTCPAddrPort(ctx, netip.AddrPortFrom(addr, wglink.InnerPort)); err == nil {
		_ = c.Close()
	}
}

// Incomer is what takes an accepted connection: link.Client.
type Incomer interface {
	Incoming(ctx context.Context, nc net.Conn, remote string, past func())
}

// Serve accepts on ln until it closes or ctx ends, and hands each connection
// from a known peer to c under the pending limits. A connection from an
// address that is no peer's is dropped.
func (n *Net) Serve(ctx context.Context, ln net.Listener, c Incomer) {
	var delay time.Duration
	for {
		conn, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return
			}
			delay = min(max(2*delay, 5*time.Millisecond), time.Second)
			sleep := n.Sleep
			if sleep == nil {
				sleep = realSleep
			}
			if !sleep(delay, ctx.Done()) {
				return
			}
			continue
		}
		delay = 0
		n.admit(ctx, conn, c)
	}
}

func (n *Net) admit(ctx context.Context, conn net.Conn, c Incomer) {
	var src netip.Addr
	if ta, ok := conn.RemoteAddr().(*net.TCPAddr); ok {
		src = ta.AddrPort().Addr().Unmap()
	}
	key, ok := n.Peers.Key(src)
	if !ok {
		_ = conn.Close()
		return
	}
	release, ok := n.Limits.Take(key)
	if !ok {
		_ = conn.Close()
		return
	}
	oc := own.Wrap(conn)
	if n.beforeAdd != nil {
		n.beforeAdd()
	}
	n.Chans.Add(key, oc)
	n.recheck(key, oc)
	n.wg.Add(1)
	joined.Go(&n.wg, func() {
		defer func() {
			if n.Trace != nil {
				n.Trace("handoff-ended")
			}
		}()
		c.Incoming(ctx, oc, wglink.RouteAddress(key), release)
	})
}

// Wait returns once every connection handed to Warren has been let go: cancel
// the context given to Serve first.
func (n *Net) Wait() { n.wg.Wait() }

// Listen starts the listener on the node's own tunnel address.
func (n *Net) Listen(self netip.Addr) (net.Listener, error) {
	ln, err := n.Stack.ListenTCPAddrPort(netip.AddrPortFrom(self, wglink.InnerPort))
	if err != nil {
		return nil, fmt.Errorf("listening in the private stack: %w", err)
	}
	return ln, nil
}
