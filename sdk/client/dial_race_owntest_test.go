//go:build owntest

package client_test

import (
	"context"
	"errors"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/own"
	"github.com/warren-mesh/warren-mesh/sdk/client"
)

// The context ends after the dial read a bare 101 and before Step decided:
// Step's rule is that the context wins, so the caller gets a timeout to
// retry, not a refusal that Redial would take as final. (The owntest build
// lets the test end the context at the named point.)
func TestDialCancelAsABareUpgradeArrives(t *testing.T) {
	c := hijacked(t, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\n\r\n", nil, true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := func(p string) {
		if p == "step:f-returned" {
			cancel()
		}
	}
	own.Hook.Store(&f)
	defer own.Hook.Store(nil)
	_, err := c.Dial(ctx, "x@y", "")
	var e *client.Error
	if !errors.Is(err, context.Canceled) || errors.As(err, &e) {
		t.Fatalf("got %T %v, want context.Canceled and no *client.Error", err, err)
	}
}
