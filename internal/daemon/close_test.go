package daemon

import (
	"context"
	"net"
	"net/http"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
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
// daemon, mesh or peer code.
func leakedAfter(before map[string]string) []string {
	var out []string
	for id, block := range goroutineStacks() {
		if _, old := before[id]; old {
			continue
		}
		frames, creator, _ := strings.Cut(block, "created by")
		if strings.Contains(creator, "_test.go") {
			continue // the test's own goroutines (still unwinding after their Done) are not the daemon's
		}
		if strings.Contains(frames, "(*Daemon).tracked.func1") {
			// A request goroutine is the server's, not the daemon's: the
			// daemon's part of it is the tracked closure, and a handler
			// still running is caught by the inflight check, which does not
			// depend on when this snapshot lands. What is left of such a
			// goroutine after Close is only it unwinding past its Done.
			// Anything a handler started has its own stack and is checked.
			continue
		}
		for _, pkg := range []string{"internal/daemon.", "internal/mesh.", "internal/peer.", "sdk/go/lib/httpx."} {
			if strings.Contains(frames, "warren-mesh/"+pkg) {
				out = append(out, block)
				break
			}
		}
	}
	return out
}

// Close waits for the loop, the reconcile and distribution passes, the role
// sockets and the requests in flight: when it returns, none of them is left
// to use the closed store.
func TestCloseJoinsEverythingTheDaemonStarted(t *testing.T) {
	before := goroutineStacks()
	root := tmp(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	d, err := Start(ctx, Config{StateDir: filepath.Join(root, "s"), RuntimeDir: filepath.Join(root, "r"), Log: quietLog(),
		LoopTick: 5 * time.Millisecond, FullEvery: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if err := d.node.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	d.joined()
	apply(t, d, man(object.KindExternalProgram, "p", map[string]any{}), service("s", "p", nil))
	testwait.For(t, "a pass ran after the apply", func() bool { return d.recGen.Load() > 0 })

	// Requests keep arriving on the control socket while the daemon closes.
	client := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", filepath.Join(root, "r", "control.sock"))
	}}}
	var requests sync.WaitGroup
	var served atomic.Int64
	stopRequests := make(chan struct{})
	requests.Add(1)
	go func() {
		defer requests.Done()
		for {
			select {
			case <-stopRequests:
				return
			default:
			}
			if resp, err := client.Get("http://daemon/v1/control/status"); err == nil {
				resp.Body.Close()
				served.Add(1)
			}
		}
	}()
	testwait.For(t, "requests are being served", func() bool { return served.Load() > 3 })

	closed := make(chan struct{})
	go func() {
		defer close(closed)
		d.Close()
	}()
	d.Close() // concurrent and repeated: returns after the first has finished
	<-closed
	close(stopRequests)
	requests.Wait()
	client.CloseIdleConnections()
	if n := d.inflight.Load(); n != 0 {
		t.Fatalf("%d requests still inside their handler when Close returned", n)
	}
	if left := leakedAfter(before); len(left) > 0 {
		t.Fatalf("%d goroutines outlived Close:\n%s", len(left), strings.Join(left, "\n\n"))
	}
}
