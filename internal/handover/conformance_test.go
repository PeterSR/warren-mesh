//go:build unix

package handover

import (
	"net"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/conntest"
	"github.com/warren-mesh/warren-mesh/internal/testwait"
)

// The socket Receive returns is the one the rest of Warren reads and writes,
// so it keeps the promises of a connection.
func TestReceivedSocketConforms(t *testing.T) {
	conntest.Conformance(t, conntest.Pair{
		Name:      "received",
		HalfClose: true,
		New: func(t testing.TB) (net.Conn, net.Conn) {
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
		},
	})
}
