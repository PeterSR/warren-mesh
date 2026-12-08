package mesh

import (
	"context"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/linkapi"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/joined"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// goroutineStacks is the stack of every goroutine but the caller's, by id.
func goroutineStacks() map[string]string {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	out := map[string]string{}
	for i, block := range strings.Split(string(buf), "\n\n") {
		if i == 0 {
			continue // the caller
		}
		id, _, _ := strings.Cut(strings.TrimPrefix(block, "goroutine "), " ")
		out[id] = block
	}
	return out
}

// leakedAfter is the goroutines started since before that still run in the
// mesh or peer code. It is exact for what the node counts: that ends inside
// sdk/go/lib/joined, whose frames are not scanned.
func leakedAfter(before map[string]string) []string {
	var out []string
	for id, block := range goroutineStacks() {
		if _, old := before[id]; old {
			continue
		}
		frames, creator, _ := strings.Cut(block, "created by")
		if strings.Contains(creator, "_test.go") {
			continue // the test's own goroutines (the ones that call Run) are not the node's
		}
		if strings.Contains(frames, "warren-mesh/internal/mesh.") || strings.Contains(frames, "warren-mesh/internal/peer.") {
			out = append(out, block)
		}
	}
	return out
}

// Close waits for what the node started: when it returns, no pass, dial,
// session or link goroutine is left to use the closed store.
func TestCloseJoinsEverythingTheNodeStarted(t *testing.T) {
	// Every counted goroutine and request lingers 300 ms after its Done: see
	// the daemon's close test.
	defer joined.SetAfterDone(300 * time.Millisecond)()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	before := goroutineStacks()
	a, b := startNode(t, ctx, "laptop"), startNode(t, ctx, "server")
	// The link's request that is held open ends when the node closes its
	// links, and calls setRoutes with nil routes on net/http's goroutine. A
	// slow setRoutes there must be waited for: Close counts that request.
	slowRoutes := func(rs []linkapi.Route) {
		if rs == nil {
			time.Sleep(300 * time.Millisecond) // testwait:ok a deliberately slow callback, the thing under test
		}
	}
	a.inSetRoutes.Store(&slowRoutes)
	b.inSetRoutes.Store(&slowRoutes)
	a.sees(b)
	b.sees(a)
	waitLink(t, a)
	waitLink(t, b)
	if err := a.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	code, err := a.Invite("", "tcp", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Join(ctx, JoinOptions{Code: &code}); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "channel up", func() bool { return len(a.PeersUp()) == 1 && len(b.PeersUp()) == 1 })
	// Keep the sessions busy while the nodes close.
	if _, err := a.Engine().Publish(program(a.Self(), "app"), false); err != nil {
		t.Fatal(err)
	}

	closed := make(chan struct{})
	go func() {
		defer close(closed)
		_ = a.Close()
	}()
	// A second, concurrent Close returns once the first has finished.
	_ = a.Close()
	<-closed
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	// No waiting: the goroutines are gone the moment Close returns.
	if left := leakedAfter(before); len(left) > 0 {
		t.Fatalf("%d goroutines outlived Close:\n%s", len(left), strings.Join(left, "\n\n"))
	}
	if _, err := a.AddLink(ctx, "late", "tcp", t.TempDir()); err == nil {
		t.Fatal("a closed node took a link")
	}
}
