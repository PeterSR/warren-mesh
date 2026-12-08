//go:build !owntest

package own

import (
	"os"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/conntest"
)

// A test that leaves a descriptor open or a goroutine running fails the run,
// and so does a run in which the collector ran (see conntest.Leaks).
func TestMain(m *testing.M) { os.Exit(conntest.Leaks(m)) }
