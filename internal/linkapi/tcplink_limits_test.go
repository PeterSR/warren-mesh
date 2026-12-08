package linkapi

import (
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/link/tcplink"
)

// The TCP link drops connections that Warren would refuse anyway: the limit
// it keeps per address is what Warren itself lets one address have in
// handshake or waiting for a slot.
func TestTCPLinkLimitsMatchTheUnprovenLimits(t *testing.T) {
	if want := MaxUnprovenPerAddress + MaxUnprovenWaiting; tcplink.MaxPendingPerHost != want {
		t.Fatalf("tcplink.MaxPendingPerHost is %d, Warren lets one address have %d", tcplink.MaxPendingPerHost, want)
	}
	if tcplink.MaxPending < tcplink.MaxPendingPerHost {
		t.Fatalf("tcplink.MaxPending %d is below its per-address limit %d", tcplink.MaxPending, tcplink.MaxPendingPerHost)
	}
}
