package svc

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func TestToSocketsOptInAndReach(t *testing.T) {
	n := single(t, "host")
	if err := n.reg.Add(Spec{ID: "caller", Reach: rules("echo@host")}); err != nil {
		t.Fatal(err)
	}
	if err := n.reg.Add(Spec{ID: "echo", Allow: rules("caller@host")}); err != nil {
		t.Fatal(err)
	}
	serveIn(t, n, "echo", echoAll(nil))
	present(t, n, "echo")
	waitDir(t, n, "echo@host", true)
	if c, err := net.Dial("unix", n.dir("caller")+"/to/echo@host.sock"); err == nil {
		c.Close()
		t.Fatal("to/ socket created without opt-in")
	}
	c, err := openStream(n.sock("caller"), "echo@host", "")
	if err != nil {
		t.Fatal(err)
	}
	roundTrip(t, c, "reachable")
	if err := n.reg.Add(Spec{ID: "caller"}); err != nil {
		t.Fatal(err)
	}
	_, err = openStream(n.sock("caller"), "echo@host", "")
	wantErr(t, err, 403, "refused")
}

func TestStreamRecheckIgnoresUnrelatedDirectoryChanges(t *testing.T) {
	n := single(t, "host")
	if err := n.reg.Add(Spec{ID: "caller", Reach: rules("echo@host")}); err != nil {
		t.Fatal(err)
	}
	if err := n.reg.Add(Spec{ID: "echo", Allow: rules("caller@host")}); err != nil {
		t.Fatal(err)
	}
	serveIn(t, n, "echo", func(_ inbound, c net.Conn) { defer c.Close(); _, _ = io.Copy(io.Discard, c) })
	present(t, n, "echo")
	waitDir(t, n, "echo@host", true)
	c, err := openStream(n.sock("caller"), "echo@host", "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	// One check opens the stream and one is the stream guard's first look; once
	// both ran, the guard waits for a change.
	testwait.For(t, "the stream guard's first check", func() bool { return n.reg.authChecks.Load() >= 2 })
	before := n.reg.authChecks.Load()
	for range 50 {
		n.reg.mu.Lock()
		n.reg.bump(false)
		n.reg.mu.Unlock()
	}
	time.Sleep(200 * time.Millisecond) // testwait:ok negative check: bumps that change no policy must cause no re-check
	if got := n.reg.authChecks.Load(); got != before {
		t.Fatalf("%d re-checks for directory bumps that change no policy", got-before)
	}
	n.reg.mu.Lock()
	n.reg.bump(true)
	n.reg.mu.Unlock()
	testwait.For(t, "re-check on a service change", func() bool { return n.reg.authChecks.Load() > before })
	_ = c.SetWriteDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok deadline passed to product code, scaled
	if _, err := c.Write([]byte("x")); err != nil {
		t.Fatal("the stream was closed:", err)
	}
}
