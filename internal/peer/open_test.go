package peer

import (
	"bufio"
	"fmt"
	"net"
	"net/http"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// Strangers announcing large open bodies share one byte budget: once it is
// spent, another large open is refused at once instead of being buffered,
// while a member's ordinary open still passes. Before, every pre-auth slot
// could buffer up to openBytes, about 256 MiB on one node.
func TestLargeOpenBodiesShareABudget(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	c := h.node("charlie", true, store.Options{})
	must(t, a.e.Genesis(a.name))
	c.join(a)
	stranger := key(t)
	announce := func() net.Conn {
		t.Helper()
		raw, err := dial(h.ctx, h, a.name, a.fp(), stranger)
		must(t, err)
		_, err = fmt.Fprintf(raw, "POST %s HTTP/1.1\r\nHost: warren\r\nContent-Length: %d\r\n\r\n", openPath, openBytes)
		must(t, err)
		return raw
	}
	var held []net.Conn
	defer func() {
		for _, c := range held {
			c.Close()
		}
	}()
	for range openBudget / openBytes {
		held = append(held, announce())
	}
	testwait.For(t, "the large opens to take the budget", func() bool { return a.n.openSpent.Load() == openBudget })

	over := announce()
	defer over.Close()
	resp, err := http.ReadResponse(bufio.NewReader(over), nil)
	must(t, err)
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("X-Warren-Error") != "busy" {
		t.Fatalf("a large open over the budget: %d %q, want 503 busy", resp.StatusCode, resp.Header.Get("X-Warren-Error"))
	}

	mesh, chain, err := c.e.Proof(c.fp())
	must(t, err)
	raw, err := dial(h.ctx, h, a.name, a.fp(), c.key)
	must(t, err)
	defer raw.Close()
	if _, err := request(raw, openPath, openRequest{Purpose: "peer", Mesh: mesh, Chain: wrapEnvelopes(chain)}, true); err != nil {
		t.Fatalf("a member's open while the budget is spent: %v", err)
	}

	for _, c := range held {
		c.Close()
	}
	held = nil
	testwait.For(t, "the budget to be given back", func() bool { return a.n.openSpent.Load() == 0 })
}
