//go:build unix

package fsutil

import (
	"path/filepath"
	"syscall"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// A FIFO at the path must not block the check: an apply would hold its lock
// until a writer appeared.
func TestCheckNotScriptSkipsFIFO(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fifo")
	if err := syscall.Mkfifo(path, 0o600); err != nil {
		t.Skip(err)
	}
	done := make(chan error, 1)
	go func() { done <- CheckNotScript(path) }()
	if err, _ := testwait.Recv(t, done, "CheckNotScript to return on a FIFO"); err != nil {
		t.Fatalf("CheckNotScript(fifo) = %v, want nil", err)
	}
}
