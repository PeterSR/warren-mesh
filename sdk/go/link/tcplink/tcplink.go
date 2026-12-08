// Package tcplink is a plain TCP link: it listens on an address, dials
// addresses, and reports a fixed list of routes. It proves nothing about who
// is at an address; Warren's key check does that. It serves tests and LANs.
package tcplink

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/link"
)

// Connections accepted but not yet handed to Warren are limited, because
// anyone who can reach the port can open them: at most maxPending in all
// and maxPendingPerHost from one address (grouped as Warren groups them, so
// an IPv6 /64, usually a whole LAN, counts as one). Warren answers the
// hand-over within milliseconds, or after it has waited for one of the
// address's handshake slots (up to 3 s); the per-address figure is what
// Warren itself lets one address have in handshake (8) or waiting for that
// (32), so connections Warren would refuse anyway are dropped here, before
// they cost Warren a request.
const (
	// MaxPending and MaxPendingPerHost are the limits, exported so Warren's
	// own tests can hold them to what the core allows (and so a plugin that
	// builds on this link can read them).
	MaxPending        = 256
	MaxPendingPerHost = 8 + 32

	maxPending        = MaxPending
	maxPendingPerHost = MaxPendingPerHost
)

// Link is a running TCP link.
type Link struct {
	Client *link.Client
	ln     net.Listener

	mu      sync.Mutex
	pending int
	perHost map[string]int
}

type tcpNet struct{}

func (tcpNet) Dial(ctx context.Context, address string) (net.Conn, error) {
	var d net.Dialer
	return d.DialContext(ctx, "tcp", address)
}

// Listen starts listening on addr ("127.0.0.1:0" in tests) for the plugin of
// the given link.sock. Self's address is the listener's address.
func Listen(ctx context.Context, socket, name, addr string) (*Link, error) {
	ln, err := link.ListenRetry(ctx, addr)
	if err != nil {
		return nil, err
	}
	c := &link.Client{Socket: socket, Self: link.Self{Name: name, Address: ln.Addr().String()}, Net: tcpNet{}}
	return &Link{Client: c, ln: ln, perHost: map[string]int{}}, nil
}

// Address is where this link listens.
func (l *Link) Address() string { return l.ln.Addr().String() }

// Run serves until ctx ends.
func (l *Link) Run(ctx context.Context) error {
	go func() {
		<-ctx.Done()
		l.ln.Close()
	}()
	go l.accept(ctx)
	return l.Client.Run(ctx)
}

func (l *Link) accept(ctx context.Context) {
	var delay time.Duration
	for {
		c, err := l.ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return
			}
			// Out of file descriptors and the like: wait and accept again
			// rather than stop listening for good.
			delay = min(max(2*delay, 5*time.Millisecond), time.Second)
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				return
			}
			continue
		}
		delay = 0
		remote := c.RemoteAddr().String()
		release, ok := l.take(link.AddressGroup(remote))
		if !ok {
			_ = c.Close()
			continue
		}
		go l.Client.Incoming(ctx, c, remote, release)
	}
}

// take counts one connection from host group against the pending limits and
// returns its release, or false if a limit is reached.
func (l *Link) take(group string) (func(), bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.pending >= maxPending || (group != "" && l.perHost[group] >= maxPendingPerHost) {
		return nil, false
	}
	l.pending++
	if group != "" {
		l.perHost[group]++
	}
	return func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.pending--
		if group != "" {
			if l.perHost[group]--; l.perHost[group] == 0 {
				delete(l.perHost, group)
			}
		}
	}, true
}
