//go:build owntest

package client_test

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/client"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
)

// The context ends after the dial read the answer and before Step decided:
// Step's rule is that the context wins, so the caller gets a timeout to
// retry, whether the answer was a good 101 (the dial would have succeeded) or
// a bare one (which would be a refusal that Redial takes as final). The
// owntest build lets the test end the context at the named point, and only
// for the connection under test, found by the socket it dials, so that a
// goroutine left by an earlier test cannot trigger it.
func TestDialCancelAsTheAnswerArrives(t *testing.T) {
	for name, answer := range map[string]string{
		"a good 101": "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: warren-stream\r\n\r\n",
		"a bare 101": "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\n\r\n",
	} {
		t.Run(name, func(t *testing.T) {
			c, sock := hijackedAt(t, answer, nil, true)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			f := func(p string, remote net.Addr) {
				if p == "step:f-returned" && remote != nil && remote.String() == sock {
					cancel()
				}
			}
			own.Hook.Store(&f)
			defer own.Hook.Store(nil)
			s, err := c.Dial(ctx, "x@y", "")
			var e *client.Error
			if !errors.Is(err, context.Canceled) || errors.As(err, &e) {
				if s != nil {
					s.Close()
				}
				t.Fatalf("got %T %v, want context.Canceled and no *client.Error", err, err)
			}
		})
	}
}
