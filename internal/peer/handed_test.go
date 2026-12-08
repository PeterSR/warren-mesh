//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package peer

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/handover"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// handedSocket is a TCP connection as Warren gets it from a link plugin: by
// handover, with the plugin keeping its own copy of the socket. warren is
// Warren's end, far the remote end, and block is the plugin making the shared
// file description blocking, which is allowed to do.
func handedSocket(t *testing.T) (warren, far net.Conn, block func()) {
	t.Helper()
	dir, err := os.MkdirTemp("", "hs")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	uln, err := net.Listen("unix", filepath.Join(dir, "s"))
	if err != nil {
		t.Fatal(err)
	}
	defer uln.Close()
	pluginU, err := net.Dial("unix", uln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	warrenU, err := uln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pluginU.Close(); warrenU.Close() })

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	far, err = net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { far.Close() })
	mine, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { mine.Close() })

	sent := make(chan error, 1)
	go func() {
		if err := handover.ReadAsk(pluginU); err != nil {
			sent <- err
			return
		}
		if err := handover.Send(pluginU, mine); err != nil {
			sent <- err
			return
		}
		sent <- handover.ReadAck(pluginU)
	}()
	if err := handover.WriteAsk(warrenU); err != nil {
		t.Fatal(err)
	}
	warren, err = handover.Receive(warrenU, time.Now().Add(testwait.Timeout())) // testwait:ok the receive's own deadline, as a safety net
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { warren.Close() })
	if err := handover.WriteAck(warrenU); err != nil {
		t.Fatal(err)
	}
	if err, _ := testwait.Recv(t, sent, "the plugin to finish the handover"); err != nil {
		t.Fatal(err)
	}
	return warren, far, func() {
		rc, err := mine.(*net.TCPConn).SyscallConn()
		if err != nil {
			t.Fatal(err)
		}
		if err := rc.Control(func(fd uintptr) {
			if err := syscall.SetNonblock(int(fd), false); err != nil {
				t.Error(err)
			}
		}); err != nil {
			t.Fatal(err)
		}
	}
}

// A plugin that makes the handed over socket blocking must not keep Warren's
// reads from ending at their deadline, nor hold the channel's pre-auth slot.
func TestHandedSocketMadeBlockingStillTimesOut(t *testing.T) {
	h := newHarness(t)
	a := h.node("a", false, store.Options{})
	a.n.acceptTimeout = 200 * time.Millisecond
	warren, far, block := handedSocket(t)

	done := make(chan struct{})
	go func() {
		defer close(done)
		a.n.Incoming(a.ctx, own.Wrap(warren), "203.0.113.7:4000", nil)
	}()
	if _, _, err := authenticate(a.ctx, far, key(t), false); err != nil {
		t.Fatal(err)
	}
	block()
	testwait.Closed(t, done, "the channel to be dropped at its deadline")
	if n := len(a.n.preauth); n != 0 {
		t.Fatalf("%d pre-auth slots still taken", n)
	}
}

// Cancelling an open on a socket the plugin made blocking returns at once and
// does not wait for the other end.
func TestOpenStreamCancelOnBlockingHandedSocket(t *testing.T) {
	h := newHarness(t)
	a := h.node("a", false, store.Options{})
	b := h.node("b", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	warren, far, block := handedSocket(t)
	asked := make(chan struct{})
	go func() {
		// The far end proves a's key, reads the open and never answers it.
		c, _, err := authenticate(h.ctx, far, a.key, true)
		if err != nil {
			return
		}
		_, _ = c.Read(make([]byte, 1))
		close(asked)
	}()
	ctx, cancel := context.WithCancel(a.ctx)
	defer cancel()
	type result struct {
		c   net.Conn
		err error
	}
	res := make(chan result, 1)
	go func() {
		c, err := b.n.OpenStream(ctx, linkFunc(func(context.Context, string) (*own.Conn, error) { return own.Wrap(warren), nil }), "a", a.fp(), nil)
		r := result{err: err}
		if c != nil { // not a nil *own.Conn inside a non-nil net.Conn
			r.c = c
		}
		res <- r
	}()
	testwait.Closed(t, asked, "the open to reach the far end")
	block()
	cancel()
	r, _ := testwait.Recv(t, res, "the cancelled open to return")
	if r.c != nil || r.err == nil {
		t.Fatalf("cancelled open returned %v, %v", r.c, r.err)
	}
}
