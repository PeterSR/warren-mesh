//go:build unix

package handover

import (
	"errors"
	"net"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/conntest"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// The socket Receive returns is the one the rest of Warren reads and writes,
// so it keeps the promises of a connection.
func TestReceivedSocketConforms(t *testing.T) {
	received := func(t testing.TB) (net.Conn, net.Conn) {
		plugin, warren := unixPair(t)
		sender, far := tcpPair(t)
		sent := make(chan error, 1)
		go func() {
			if err := ReadAsk(plugin); err != nil {
				sent <- err
				return
			}
			if err := Send(plugin, sender); err != nil {
				sent <- err
				return
			}
			sent <- ReadAck(plugin)
		}()
		if err := WriteAsk(warren); err != nil {
			t.Fatal(err)
		}
		got, err := Receive(warren, time.Now().Add(testwait.Timeout())) // testwait:ok the receive's own deadline, as a safety net
		if err != nil {
			t.Fatal(err)
		}
		if err := WriteAck(warren); err != nil {
			t.Fatal(err)
		}
		if err, _ := testwait.Recv(t, sent, "the sender to finish"); err != nil {
			t.Fatal(err)
		}
		_ = sender.Close() // the sender's copy, closed after the acknowledgement
		return got, far
	}
	conntest.Conformance(t, conntest.Pair{
		Name:      "received",
		HalfClose: true,
		New:       received,
	})
	// Under an owner it is what the rest of Warren holds, and it can be
	// interrupted: a blocked Read ends
	// at once, and nothing is read from it afterwards.
	conntest.Conformance(t, conntest.Pair{
		Name:      "received under own",
		HalfClose: true,
		Interrupt: func(c net.Conn) { c.(*own.Conn).Interrupt() },
		New: func(t testing.TB) (net.Conn, net.Conn) {
			got, far := received(t)
			return own.Wrap(got), far
		},
	})
}

// A plugin that kept a copy of a socket it handed over can make the shared
// description blocking. The owner's Interrupt must still end a Read and a
// Write that are stuck on it, and both must say ErrInterrupted, not a
// stream end or a timeout.
func TestInterruptEndsReadAndWriteOnAReceivedBlockingSocket(t *testing.T) {
	got, _, block := handedOver(t)
	c := own.Wrap(got)
	defer c.Close()
	block()
	read := make(chan error, 1)
	go func() { _, err := c.Read(make([]byte, 1)); read <- err }()
	write := make(chan error, 1)
	go func() {
		buf := make([]byte, 1<<16)
		for { // the far end reads nothing: the buffers fill, then a write waits
			if _, err := c.Write(buf); err != nil {
				write <- err
				return
			}
		}
	}()
	time.Sleep(300 * time.Millisecond) // testwait:ok both must be asleep in the kernel before the interrupt
	c.Interrupt()
	if err, _ := testwait.Recv(t, read, "the Read to wake"); !errors.Is(err, own.ErrInterrupted) {
		t.Fatalf("Read = %v, want own.ErrInterrupted", err)
	}
	if err, _ := testwait.Recv(t, write, "the Write to wake"); !errors.Is(err, own.ErrInterrupted) {
		t.Fatalf("Write = %v, want own.ErrInterrupted", err)
	}
}
