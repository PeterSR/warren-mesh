//go:build !windows

package daemon

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// A supervisor treats supervisor.sock answering as the daemon being ready,
// and its callers then use control.sock. So control.sock has to exist
// before supervisor.sock does.
func TestControlSocketExistsBeforeSupervisorSocket(t *testing.T) {
	root := tmp(t)
	rt := filepath.Join(root, "r")
	seen := make(chan bool, 1)
	go func() {
		deadline := time.Now().Add(testwait.Timeout()) // testwait:ok a tight poll is what catches the order
		for time.Now().Before(deadline) {
			if _, err := os.Lstat(filepath.Join(rt, "supervisor.sock")); err == nil {
				_, cerr := os.Lstat(filepath.Join(rt, "control.sock"))
				seen <- cerr == nil
				return
			}
		}
		seen <- false
	}()
	ctx, cancel := context.WithCancel(context.Background())
	d, err := Start(ctx, Config{StateDir: filepath.Join(root, "s"), RuntimeDir: rt, Log: quietLog()})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() { cancel(); d.Close() })
	if ok, _ := testwait.Recv(t, seen, "supervisor.sock to appear"); !ok {
		t.Fatal("supervisor.sock appeared before control.sock")
	}
}
