package conntest

import (
	"io"
	"net"
	"sync"
	"testing"
)

// Fault is a misbehaving far end.
type Fault int

const (
	// Silent reads and never writes or closes.
	Silent Fault = iota
	// HalfCloseOnly sends its FIN and keeps the connection open, reading,
	// until the test ends. far must have a CloseWrite.
	HalfCloseOnly
	// ResetAfterHead writes some bytes and then resets the connection
	// (SO_LINGER 0). far must be a *net.TCPConn.
	ResetAfterHead
	// CloseWhileWriting closes as soon as mine writes something, so that
	// mine's large write meets a closed peer.
	CloseWhileWriting
)

// Behave makes far act out fault in a goroutine that the test's cleanup
// ends and joins. The test must not use far itself afterwards.
func Behave(t testing.TB, far net.Conn, fault Fault) {
	t.Helper()
	var play func()
	switch fault {
	case Silent:
		play = func() { _, _ = io.Copy(io.Discard, far) }
	case HalfCloseOnly:
		cw, ok := far.(interface{ CloseWrite() error })
		if !ok {
			t.Fatalf("HalfCloseOnly needs a far end with CloseWrite, have %T", far)
		}
		play = func() {
			_ = cw.CloseWrite()
			_, _ = io.Copy(io.Discard, far)
		}
	case ResetAfterHead:
		tc, ok := far.(*net.TCPConn)
		if !ok {
			t.Fatalf("ResetAfterHead needs a *net.TCPConn far end, have %T", far)
		}
		play = func() {
			_, _ = tc.Write([]byte("HTTP/1.1 200 OK\r\n"))
			_ = tc.SetLinger(0)
			_ = tc.Close()
		}
	case CloseWhileWriting:
		play = func() {
			_, _ = far.Read(make([]byte, 1))
			_ = far.Close()
		}
	default:
		t.Fatalf("unknown fault %d", fault)
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); play() }()
	t.Cleanup(func() { _ = far.Close(); wg.Wait() })
}
