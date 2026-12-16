//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package peer

import (
	"net"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/handover"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/conntest"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// A TCP socket a link plugin handed over is a *handover received socket, not
// a *net.TCPConn, and a reset on it still counts as a lost peer.
func TestAResetOnAHandedOverTCPPipeIsCounted(t *testing.T) {
	plugin, warren := conntest.SocketPair(t)
	mine, far := tcpPair()
	defer far.Close()
	sent := make(chan error, 1)
	go func() {
		if err := handover.ReadAsk(plugin); err != nil {
			sent <- err
			return
		}
		if err := handover.Send(plugin, mine); err != nil {
			sent <- err
			return
		}
		sent <- handover.ReadAck(plugin)
	}()
	must(t, handover.WriteAsk(warren))
	got, err := handover.Receive(warren, time.Now().Add(testwait.Timeout())) // testwait:ok the receive's own deadline, as a safety net
	must(t, err)
	must(t, handover.WriteAck(warren))
	if err, _ := testwait.Recv(t, sent, "the sender to finish"); err != nil {
		t.Fatal(err)
	}
	_ = mine.Close() // the sender's copy, closed after the acknowledgement
	c := own.Wrap(got)
	defer c.Close()
	e := noteEnd(c, nil)
	if !e.tcp {
		t.Fatalf("a handed over %T is not seen as TCP", got)
	}

	// A pipe that never carried data is never a loss, so the far end sends
	// one byte first.
	_, err = far.Write([]byte("x"))
	must(t, err)
	if _, err := c.Read(make([]byte, 1)); err != nil {
		t.Fatal(err)
	}

	// The far host answers with a reset instead of a FIN.
	must(t, far.(*net.TCPConn).SetLinger(0))
	must(t, far.Close())
	read := make(chan error, 1)
	go func() {
		_, err := c.Read(make([]byte, 1))
		read <- err
	}()
	if err, _ := testwait.Recv(t, read, "the read to end"); err == nil {
		t.Fatal("the read of a reset pipe succeeded")
	}
	if !e.lost(sessionPings) {
		t.Fatal("a reset on a handed over TCP pipe was not counted as a lost peer")
	}
}
