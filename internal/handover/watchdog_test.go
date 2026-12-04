//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package handover

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/testwait"
)

func watching() int {
	watch.mu.Lock()
	defer watch.mu.Unlock()
	return len(watch.conns)
}

func watchdogRunning() bool {
	watch.mu.Lock()
	defer watch.mu.Unlock()
	return watch.running
}

// A plugin that makes the socket blocking and sets no deadline at all still
// cannot hold the reads: the watchdog shuts the socket down and every read
// returns, which frees its thread. Many at once, as an idle server has.
func TestWatchdogShutsDownBlockingSockets(t *testing.T) {
	const n = 8
	res := make(chan error, n)
	for range n {
		got, _, block := handedOver(t)
		block()
		go func() { _, err := got.Read(make([]byte, 1)); res <- err }()
	}
	for range n {
		err, _ := testwait.Recv(t, res, "a blocked read to be ended by the watchdog")
		if !isTimeout(err) {
			t.Fatalf("read: %v, want a timeout", err)
		}
	}
}

// Operations after the kill see the plain closed or EOF error, not a timeout.
func TestWatchdogErrorOnlyForOperationsInFlight(t *testing.T) {
	got, _, block := handedOver(t)
	block()
	res := make(chan error, 1)
	go func() { _, err := got.Read(make([]byte, 1)); res <- err }()
	if err, _ := testwait.Recv(t, res, "the watchdog to end the read"); !isTimeout(err) {
		t.Fatalf("in flight: %v, want a timeout", err)
	}
	if _, err := got.Read(make([]byte, 1)); err == nil || isTimeout(err) {
		t.Fatalf("after the kill: %v, want EOF or closed, not a timeout", err)
	}
}

// A healthy socket that sits idle, read or not, is never touched.
func TestWatchdogLeavesAHealthySocketAlone(t *testing.T) {
	watchEvery.Store(int64(20 * time.Millisecond))
	t.Cleanup(func() { watchEvery.Store(int64(time.Second)) })
	got, far, _ := handedOver(t)
	res := make(chan error, 1)
	buf := make([]byte, 1)
	go func() { _, err := io.ReadFull(got, buf); res <- err }()
	// A watchdog left by an earlier test may still sleep its full second, so
	// count rounds rather than time: three whole looks with the read in flight.
	testwait.For(t, "the read to be in flight", func() bool { return got.(*received).inflight.Load() > 0 })
	from := watch.rounds.Load()
	testwait.For(t, "three watchdog rounds", func() bool { return watch.rounds.Load() >= from+3 })
	select {
	case err := <-res:
		t.Fatalf("an idle read of a healthy socket ended: %v", err)
	default:
	}
	if _, err := far.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	if err, _ := testwait.Recv(t, res, "the read to get its byte"); err != nil || buf[0] != 'x' {
		t.Fatalf("read: %q, %v", buf, err)
	}
	if _, err := got.Write([]byte("y")); err != nil {
		t.Fatalf("write: %v", err)
	}
}

// The watchdog runs while a connection is registered and no longer.
func TestWatchdogExitsWhenNoConnectionRemains(t *testing.T) {
	watchEvery.Store(int64(20 * time.Millisecond))
	t.Cleanup(func() { watchEvery.Store(int64(time.Second)) })
	var cs []net.Conn
	for range 3 {
		got, _, _ := handedOver(t)
		cs = append(cs, got)
	}
	if !watchdogRunning() {
		t.Fatal("no watchdog with connections registered")
	}
	for _, c := range cs {
		c.Close()
	}
	testwait.For(t, "the watchdog to exit", func() bool { return !watchdogRunning() })
	if n := watching(); n != 0 {
		t.Fatalf("%d connections still registered", n)
	}
}
