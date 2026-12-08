package tslink

import (
	"context"
	"net"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/link"
)

func (p *Plugin) hostPort(ip string) string { return net.JoinHostPort(ip, strconv.Itoa(p.cfg.Port)) }

// tsNet dials from the tailnet address, so the peer's whois sees this device
// whatever the routing table says.
type tsNet struct{ ip *atomic.Value }

func (n tsNet) Dial(ctx context.Context, addr string) (net.Conn, error) {
	ip, _ := n.ip.Load().(string)
	d := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.ParseIP(ip)}}
	return d.DialContext(ctx, "tcp", addr)
}

// linkLoop keeps the link client's self and routes in step with tailscaled.
// The client serves dial.sock, holds the routes request and hands over
// incoming channels.
func (p *Plugin) linkLoop(ctx context.Context) {
	go func() { _ = p.client.Run(ctx) }()
	var lastSelf link.Self
	var lastRoutes []link.Route
	t := time.NewTicker(p.cfg.PollInterval)
	defer t.Stop()
	for {
		self, peers, err := p.api.Snapshot(ctx, p.cfg.Tag)
		if err != nil {
			p.log.Warn("tailscale status failed", "err", err)
		} else {
			p.selfIP.Store(self.IP)
			rs := make([]link.Route, 0, min(len(peers), 1024))
			for _, d := range peers[:min(len(peers), 1024)] {
				rs = append(rs, link.Route{Name: d.Name, Address: p.hostPort(d.IP)})
			}
			slices.SortFunc(rs, func(a, b link.Route) int {
				return strings.Compare(a.Name+"\x00"+a.Address, b.Name+"\x00"+b.Address)
			})
			s := link.Self{Name: self.Name, Address: p.hostPort(self.IP)}
			if s != lastSelf || !slices.Equal(rs, lastRoutes) {
				p.client.Update(s, rs)
				lastSelf, lastRoutes = s, rs
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// listenLoop listens on the tailnet address and hands accepted connections
// to Warren as incoming channels.
func (p *Plugin) listenLoop(ctx context.Context) {
	var ln net.Listener
	var ip string
	var slots = make(chan struct{}, 64) // connections not yet past whois and the channel handshake
	defer func() {
		if ln != nil {
			ln.Close()
		}
	}()
	t := time.NewTicker(p.cfg.PollInterval)
	defer t.Stop()
	delay := p.cfg.BackoffMin
	for {
		self, _, err := p.api.Snapshot(ctx, p.cfg.Tag)
		if err == nil && (ln == nil || self.IP != ip) {
			if ln != nil {
				ln.Close()
				ln = nil
			}
			// DECIDE: bind only the tailnet IPv4 address, and rebind when
			// tailscaled reports a different one.
			l, lerr := net.Listen("tcp", p.hostPort(self.IP))
			if lerr != nil {
				err = lerr
			} else {
				ln, ip = l, self.IP
				go p.acceptLoop(ctx, l, slots)
			}
		}
		wait := p.cfg.PollInterval
		if err != nil && ln == nil {
			p.log.Warn("cannot listen yet; another program or mesh on this host may use the port, set a different one in the Link's shared section", "err", err)
			wait = delay
			if delay *= 2; delay > p.cfg.BackoffMax {
				delay = p.cfg.BackoffMax
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

func (p *Plugin) acceptLoop(ctx context.Context, ln net.Listener, slots chan struct{}) {
	for {
		c, err := ln.Accept()
		if err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				continue
			}
			return
		}
		select {
		case slots <- struct{}{}:
			go func() {
				release := sync.OnceFunc(func() { <-slots })
				defer release()
				p.incoming(ctx, c, release)
			}()
		default:
			c.Close()
		}
	}
}

// incoming hands c to Warren if the peer is tagged; release frees its
// handshake slot once the channel is handed over.
func (p *Plugin) incoming(ctx context.Context, c net.Conn, release func()) {
	remote := c.RemoteAddr().String()
	host, _, err := net.SplitHostPort(remote)
	if err != nil {
		c.Close()
		return
	}
	wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	_, tagged, err := p.api.Whois(wctx, host, p.cfg.Tag)
	cancel()
	// DECIDE: this filter only saves Warren work on strangers; the identity
	// of the peer is proved by Warren inside the channel, not here.
	if err != nil || !tagged {
		c.Close()
		return
	}
	p.client.Incoming(ctx, c, remote, release)
}

func (p *Plugin) linkSock() string { return filepath.Join(p.cfg.Dir, "link.sock") }
