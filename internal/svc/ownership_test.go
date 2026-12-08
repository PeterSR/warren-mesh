package svc

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// The caller's own outbound slot is held by its open stream until the stream
// ends: with room at every service, only the caller's cap can refuse.
func TestCallerOutboundSlotsAreHeldByOpenStreams(t *testing.T) {
	n := single(t, "laptop")
	if err := n.reg.Add(Spec{ID: "a", Reach: rules("*@*")}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"b", "c"} {
		if err := n.reg.Add(Spec{ID: id, Allow: rules("a@laptop")}); err != nil {
			t.Fatal(err)
		}
		serveIn(t, n, id, func(in inbound, c net.Conn) { defer c.Close(); _, _ = io.Copy(io.Discard, c) })
		present(t, n, id)
		waitDir(t, n, id+"@laptop", true)
	}
	var open []net.Conn
	defer func() {
		for _, c := range open {
			c.Close()
		}
	}()
	for i := 0; i < MaxStreamsPerLocal; i++ {
		id := "b"
		if i%2 == 1 {
			id = "c"
		}
		c, err := openStream(n.sock("a"), id+"@laptop", "")
		if err != nil {
			t.Fatalf("stream %d to %s: %v", i, id, err)
		}
		open = append(open, c)
	}
	_, err := openStream(n.sock("a"), "b@laptop", "")
	ue, ok := err.(*upgrade.Error)
	if !ok || ue.Status != 429 || !strings.Contains(ue.Detail, "for a") {
		t.Fatalf("got %v, want 429 busy from a's own outbound cap", err)
	}
}

// Stopping the registry interrupts the streams it delivered, though the
// service and the client both stay silent.
func TestRegistryStopEndsDeliveredStreams(t *testing.T) {
	n := single(t, "laptop")
	if err := n.reg.Add(Spec{ID: "a", Reach: rules("*@*")}); err != nil {
		t.Fatal(err)
	}
	if err := n.reg.Add(Spec{ID: "b", Allow: rules("a@laptop")}); err != nil {
		t.Fatal(err)
	}
	held := make(chan struct{}, 1)
	serveIn(t, n, "b", func(in inbound, c net.Conn) { defer c.Close(); held <- struct{}{}; _, _ = io.Copy(io.Discard, c) })
	present(t, n, "b")
	waitDir(t, n, "b@laptop", true)
	c, err := openStream(n.sock("a"), "b@laptop", "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	testwait.Recv(t, held, "the service to take the stream")
	n.reg.cancel()                                            // the registry's context ends, as at a stop, with nothing else changing
	_ = c.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends with the stream
	if _, err := io.ReadAll(c); err != nil && !isReset(err) {
		t.Fatalf("the stream did not end: %v", err)
	}
}

// An open whose caller goes away stops waiting for the service's answer: the
// slot is given back long before the 10 s the upgrade is bounded by.
func TestOpenStopsWaitingForTheServiceWhenTheCallerLeaves(t *testing.T) {
	n := single(t, "laptop")
	if err := n.reg.Add(Spec{ID: "a", Reach: rules("*@*")}); err != nil {
		t.Fatal(err)
	}
	if err := n.reg.Add(Spec{ID: "b", Allow: rules("a@laptop")}); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("unix", filepath.Join(n.dir("b"), Instance, "in.sock"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	asked := make(chan net.Conn, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		if _, err := http.ReadRequest(bufio.NewReader(c)); err == nil {
			asked <- c // asked, and never answered
		}
	}()
	t.Cleanup(func() {
		select {
		case c := <-asked:
			c.Close()
		default:
		}
	})
	present(t, n, "b")
	waitDir(t, n, "b@laptop", true)
	caller, err := net.Dial("unix", n.sock("a"))
	if err != nil {
		t.Fatal(err)
	}
	req, _ := http.NewRequest("POST", "http://warren/v1/service/streams", nil)
	req.Header.Set(HeaderTo, "b@laptop")
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "warren-stream")
	if err := req.Write(caller); err != nil {
		t.Fatal(err)
	}
	c, _ := testwait.Recv(t, asked, "the service to be asked")
	defer c.Close()
	l := func() *local { n.reg.mu.Lock(); defer n.reg.mu.Unlock(); return n.reg.locals["b"] }()
	taken := func() int { l.in.mu.Lock(); defer l.in.mu.Unlock(); return l.in.n }
	if taken() != 1 {
		t.Fatalf("service slots in use: %d, want 1", taken())
	}
	caller.Close() // the caller gives up
	testwait.ForUpTo(t, 4*time.Second, "the slot to come back before the upgrade's own bound", func() bool { return taken() == 0 })
}

func isReset(err error) bool { return err != nil && strings.Contains(err.Error(), "reset") }

// The grant watcher of a stream ends with the stream, not with the registry:
// one that waited on nothing but the grant and the registry would pile up
// with every stream that ever opened.
func TestGrantWatcherEndsWithItsStream(t *testing.T) {
	n := single(t, "laptop")
	if err := n.reg.Add(Spec{ID: "a", Reach: rules("*@*")}); err != nil {
		t.Fatal(err)
	}
	if err := n.reg.Add(Spec{ID: "b", Allow: rules("a@laptop")}); err != nil {
		t.Fatal(err)
	}
	serveIn(t, n, "b", func(in inbound, c net.Conn) { defer c.Close(); _, _ = io.Copy(io.Discard, c) })
	present(t, n, "b")
	waitDir(t, n, "b@laptop", true)
	watchers := func() int {
		buf := make([]byte, 1<<22)
		return strings.Count(string(buf[:runtime.Stack(buf, true)]), "(*Registry).watchGrant")
	}
	base := watchers()
	conns := make([]net.Conn, 0, 5)
	for i := 0; i < 5; i++ {
		c, err := openStream(n.sock("a"), "b@laptop", "")
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, c)
	}
	testwait.For(t, "the streams to be watched", func() bool { return watchers() > base })
	for _, c := range conns {
		c.Close()
	}
	testwait.For(t, "the watchers to end with their streams", func() bool { return watchers() <= base })
}
