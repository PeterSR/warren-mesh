package tcplink

import (
	"context"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/linkapi"
)

// Listen retries a busy port, but gives up as soon as its context ends, so
// a plugin told to stop while it waits for its port stops at once.
func TestListenStopsWaitingWhenCancelled(t *testing.T) {
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(200*time.Millisecond, cancel)
	start := time.Now()
	l, err := Listen(ctx, filepath.Join(t.TempDir(), "link.sock"), "a", busy.Addr().String())
	if err == nil {
		l.ln.Close()
		t.Fatal("listened on a busy port")
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("Listen returned %v after the cancel", d)
	}
}

// Connections not yet handed to Warren are limited per address group and
// in all, and the limits come back with the hand-over.
func TestPendingLimits(t *testing.T) {
	if want := linkapi.MaxUnprovenPerAddress + linkapi.MaxUnprovenWaiting; maxPendingPerHost != want {
		t.Fatalf("maxPendingPerHost is %d, Warren lets one address have %d", maxPendingPerHost, want)
	}
	l := &Link{perHost: map[string]int{}}
	var releases []func()
	for i := range maxPendingPerHost {
		release, ok := l.take("203.0.113.7")
		if !ok {
			t.Fatalf("connection %d from one address refused", i)
		}
		releases = append(releases, release)
	}
	if _, ok := l.take("203.0.113.7"); ok {
		t.Fatal("one address went over its pending limit")
	}
	release, ok := l.take("198.51.100.3")
	if !ok {
		t.Fatal("another address was refused")
	}
	release()
	releases[0]()
	if release, ok := l.take("203.0.113.7"); !ok {
		t.Fatal("a released slot did not come back")
	} else {
		releases[0] = release
	}
	// Loopback (group "") only counts against the total.
	for len(releases) < maxPending {
		release, ok := l.take("")
		if !ok {
			t.Fatalf("refused at %d pending, limit %d", len(releases), maxPending)
		}
		releases = append(releases, release)
	}
	if _, ok := l.take("192.0.2.1"); ok {
		t.Fatal("went over the total pending limit")
	}
	for _, r := range releases {
		r()
	}
	if l.pending != 0 || len(l.perHost) != 0 {
		t.Fatalf("after every release: %d pending, %v", l.pending, l.perHost)
	}
}
