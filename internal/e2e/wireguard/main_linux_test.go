package wireguard_test

import (
	"fmt"
	"os"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testproc"
)

// sharedDir holds what every run of the test in this process shares: the
// binaries. It is owned by this test binary, so what runs from it dies with it.
var sharedDir string

func TestMain(m *testing.M) {
	dir, release, err := testproc.MkdirOwned("", "wgb-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	sharedDir = dir
	code := m.Run()
	release()
	os.Exit(code)
}
