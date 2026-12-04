package artifact

import (
	"os"
	"testing"
)

// TestMain makes the test's temporary directories private, as Warren makes
// a lib directory (0700): the store refuses one that group or others can
// open, and most tests use t.TempDir as their lib.
func TestMain(m *testing.M) {
	privateUmask()
	os.Exit(m.Run())
}
