//go:build owntest

package own

import (
	"os"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/conntest"
)

// The order suites of the owntest build run every interleaving of a few
// racing events, thousands of trials each with its own scheduler, timers and
// connections: gigabytes of garbage that a collector-less run would hold (6 GB
// of resident memory under -race, past the 2 GiB heap limit that the leak
// check tolerates). The build keeps the goroutine and descriptor checks, but a
// connection dropped without a close may be finalized before the check sees
// it. The plain build of the package, which runs the same connection tests
// without the order suites, is checked strictly.
func TestMain(m *testing.M) {
	os.Exit(conntest.LeaksAllowingGC(m, "the order suites of the owntest build allocate gigabytes of garbage in thousands of trials"))
}
