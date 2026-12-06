package link

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/conntest"
	"github.com/warren-mesh/warren-mesh/internal/handover"
	"github.com/warren-mesh/warren-mesh/internal/own"
	"github.com/warren-mesh/warren-mesh/internal/testwait"
)

// These tests pin the ownership lines of link.go: each deferred close, each
// Unread and each early close of the plugin's own connection. They assert
// right after the function under test returns, on what the far side sees
// (conntest.DrainNow), so a missing close fails at once.

// wantClosed asserts that the far side of c sees the end of the connection
// now, and returns what was queued before it.
func wantClosed(t *testing.T, c net.Conn, what string) []byte {
	t.Helper()
	b, err := conntest.DrainNow(c)
	// An aborted copy resets the connection, which ends it as well.
	if !errors.Is(err, io.EOF) && !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("%s: the connection is still open (%v, after %q)", what, err, b)
	}
	return b
}

func closeWrite(t *testing.T, c net.Conn) {
	t.Helper()
	cw, ok := c.(interface{ CloseWrite() error })
	if !ok {
		t.Fatalf("%T cannot half close", c)
	}
	if err := cw.CloseWrite(); err != nil {
		t.Fatal(err)
	}
}

// connectOn runs connect on one end of a unix socket pair, as Warren's side
// of dial.sock, and returns the other end.
func connectOn(ctx context.Context, t *testing.T, cl *Client) (warren net.Conn, done chan struct{}) {
	t.Helper()
	plugin, warren := conntest.SocketPair(t)
	done = make(chan struct{})
	go func() { defer close(done); cl.connect(ctx, own.Wrap(plugin)) }()
	return warren, done
}

func connectHead(address string, handing bool) string {
	h := fmt.Sprintf("CONNECT %s HTTP/1.1\r\nHost: %s\r\n", address, address)
	if handing {
		h += handover.Header + ": " + handover.Value + "\r\n"
	}
	return h + "\r\n"
}

// A request that gets an answer without a connection to carry (a dial that
// fails, a method that is not CONNECT, a head that does not parse) leaves
// the connection closed.
func TestConnectClosesAfterARefusal(t *testing.T) {
	cases := []struct {
		name, request, status string
	}{
		{"dial fails", connectHead("x:1", false), "HTTP/1.1 502"},
		{"not CONNECT", "GET / HTTP/1.1\r\nHost: x\r\n\r\n", "HTTP/1.1 400"},
		{"garbage", "GARBAGE GARBAGE\r\n\r\n", "HTTP/1.1 400"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cl := &Client{Net: networkFunc(func(context.Context, string) (net.Conn, error) {
				return nil, errors.New("test dial failure")
			})}
			warren, done := connectOn(context.Background(), t, cl)
			if _, err := io.WriteString(warren, tc.request); err != nil {
				t.Fatal(err)
			}
			testwait.Closed(t, done, "connect to return")
			if got := wantClosed(t, warren, "after the refusal"); !strings.HasPrefix(string(got), tc.status) {
				t.Fatalf("answered %q, want %s", got, tc.status)
			}
		})
	}
}

// Bytes Warren sends right behind the CONNECT head reach the connection
// that was dialed.
func TestConnectCopiesWhatFollowsTheRequest(t *testing.T) {
	nc, far := tcpPair(t)
	cl := &Client{Net: networkFunc(func(context.Context, string) (net.Conn, error) { return nc, nil })}
	warren, done := connectOn(context.Background(), t, cl)
	if _, err := io.WriteString(warren, connectHead("x:1", false)+"EARLY"); err != nil {
		t.Fatal(err)
	}
	closeWrite(t, warren)
	// The copy half closes nc once Warren's side ends: what it carried is all there is.
	got, err := io.ReadAll(far)
	if err != nil || string(got) != "EARLY" {
		t.Fatalf("the dialed connection got %q, %v; want the bytes behind the head", got, err)
	}
	far.Close()
	testwait.Closed(t, done, "connect to return")
	if got := wantClosed(t, warren, "after the copy"); string(got) != "HTTP/1.1 200 OK\r\n\r\n" {
		t.Fatalf("answered %q", got)
	}
}

// A request that is not a CONNECT goes to the bootstrap handler with the
// bytes already read, and the connection ends with the one answer.
func TestConnectServesTheBootstrapRequestItPeeked(t *testing.T) {
	cl := &Client{Bootstrap: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "boot "+r.URL.Path)
	})}
	warren, done := connectOn(context.Background(), t, cl)
	if _, err := io.WriteString(warren, "GET /hello HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	closeWrite(t, warren)
	got, err := io.ReadAll(warren)
	if err != nil || !strings.HasSuffix(string(got), "boot /hello") {
		t.Fatalf("answered %q, %v: the bootstrap handler did not see the request", got, err)
	}
	testwait.Closed(t, done, "connect to return")
}

// When the answer cannot be written, the connection that was dialed is
// closed, on both paths: the copy and the hand over.
func TestConnectClosesTheDialedConnectionWhenTheAnswerFails(t *testing.T) {
	for _, handing := range []bool{false, true} {
		t.Run(fmt.Sprintf("hand over %v", handing), func(t *testing.T) {
			nc, far := tcpPair(t)
			var warren net.Conn
			cl := &Client{Net: networkFunc(func(context.Context, string) (net.Conn, error) {
				warren.Close() // Warren goes away while the plugin dials
				return nc, nil
			})}
			var done chan struct{}
			warren, done = connectOn(context.Background(), t, cl)
			if _, err := io.WriteString(warren, connectHead("x:1", handing)); err != nil {
				t.Fatal(err)
			}
			testwait.Closed(t, done, "connect to return")
			wantClosed(t, far, "the dialed connection")
		})
	}
}

// A network may hand back one of Warren's own streams (a *own.Conn): the
// plugin takes it over like any other connection.
func TestConnectTakesAConnectionThatIsOwnedAlready(t *testing.T) {
	nc, far := tcpPair(t)
	go func() { _, _ = io.Copy(far, far); far.Close() }()
	cl := &Client{Net: networkFunc(func(context.Context, string) (net.Conn, error) { return own.Wrap(nc), nil })}
	warren, done := connectOn(context.Background(), t, cl)
	if _, err := io.WriteString(warren, connectHead("x:1", true)+"ping"); err != nil {
		t.Fatal(err)
	}
	closeWrite(t, warren)
	got, err := io.ReadAll(warren)
	if err != nil || string(got) != "HTTP/1.1 200 OK\r\n\r\nping" {
		t.Fatalf("answered %q, %v: want a plain 200 and the echo", got, err)
	}
	testwait.Closed(t, done, "connect to return")
}

// Cancelling the context ends a connect at each of its stages, and a cancel
// is not answered as a bad request.
func TestConnectEndsWhenItsContextDoes(t *testing.T) {
	t.Run("waiting for the request", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		// The wait is far longer than any test: only the cancel can end this.
		warren, done := connectOn(ctx, t, &Client{requestWait: time.Hour}) // testwait:ok the wait under test, lengthened
		cancel()
		testwait.Closed(t, done, "connect to return")
		if got := wantClosed(t, warren, "after the cancel"); len(got) != 0 {
			t.Fatalf("a cancel was answered with %q", got)
		}
	})
	t.Run("copying", func(t *testing.T) {
		nc, far := tcpPair(t)
		ctx, cancel := context.WithCancel(context.Background())
		cl := &Client{Net: networkFunc(func(context.Context, string) (net.Conn, error) { return nc, nil })}
		warren, done := connectOn(ctx, t, cl)
		if _, err := io.WriteString(warren, connectHead("x:1", false)); err != nil {
			t.Fatal(err)
		}
		br := bufio.NewReader(warren)
		if _, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect}); err != nil {
			t.Fatal(err)
		}
		cancel()
		testwait.Closed(t, done, "connect to return")
		wantClosed(t, warren, "Warren's end")
		wantClosed(t, far, "the dialed connection")
	})
	t.Run("waiting for the ask", func(t *testing.T) {
		nc, far := tcpPair(t)
		ctx, cancel := context.WithCancel(context.Background())
		cl := &Client{handoverWait: time.Hour, Net: networkFunc(func(context.Context, string) (net.Conn, error) { return nc, nil })} // testwait:ok the wait under test, lengthened
		warren, done := connectOn(ctx, t, cl)
		if _, err := io.WriteString(warren, connectHead("x:1", true)); err != nil {
			t.Fatal(err)
		}
		if _, err := http.ReadResponse(bufio.NewReader(warren), &http.Request{Method: http.MethodConnect}); err != nil {
			t.Fatal(err)
		}
		cancel()
		testwait.Closed(t, done, "connect to return")
		wantClosed(t, warren, "Warren's end")
		wantClosed(t, far, "the dialed connection")
	})
}

// channelServer is a Warren that accepts channel requests on a unix socket
// and lets each test play the answer on the raw connection. serve runs on
// the server's goroutine for each connection, after the request is read.
func channelServer(t *testing.T, serve func(c net.Conn, req *http.Request)) string {
	t.Helper()
	ln := unixListener(t)
	var mu sync.Mutex
	var accepted []net.Conn
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		for _, c := range accepted {
			c.Close() // the test is over: whatever a case left open
		}
	})
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			accepted = append(accepted, c)
			mu.Unlock()
			req, err := http.ReadRequest(bufio.NewReader(c))
			if err != nil {
				c.Close()
				continue
			}
			go serve(c, req)
		}
	}()
	return ln.Addr().String()
}

const answer101 = "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: warren-channel\r\n"

// incoming runs Incoming for nc and reports its return.
func incoming(ctx context.Context, cl *Client, nc net.Conn, past func()) (done chan struct{}) {
	done = make(chan struct{})
	go func() { defer close(done); cl.Incoming(ctx, nc, "peer:1", past) }()
	return done
}

// Incoming that fails to reach Warren, or is refused, leaves nothing open:
// not the connection it was given, not its own connection to Warren. past
// still runs.
func TestIncomingClosesWhatItHoldsWhenItFails(t *testing.T) {
	t.Run("no socket", func(t *testing.T) {
		nc, far := tcpPair(t)
		var pasts atomic.Int32
		cl := &Client{Socket: unixListener(t).Addr().String() + ".gone"}
		testwait.Closed(t, incoming(context.Background(), cl, nc, func() { pasts.Add(1) }), "Incoming to return")
		wantClosed(t, far, "the connection Incoming was given")
		if pasts.Load() != 1 {
			t.Fatalf("past ran %d times", pasts.Load())
		}
	})
	t.Run("refused", func(t *testing.T) {
		nc, far := tcpPair(t)
		warrens := make(chan net.Conn, 1)
		sock := channelServer(t, func(c net.Conn, _ *http.Request) {
			_, _ = io.WriteString(c, "HTTP/1.1 404 Not Found\r\nX-Warren-Error: no-target\r\nContent-Length: 0\r\n\r\n")
			warrens <- c
		})
		var pasts atomic.Int32
		done := incoming(context.Background(), &Client{Socket: sock}, nc, func() { pasts.Add(1) })
		w, _ := testwait.Recv(t, warrens, "Warren's connection")
		testwait.Closed(t, done, "Incoming to return")
		wantClosed(t, w, "Incoming's connection to Warren")
		wantClosed(t, far, "the connection Incoming was given")
		if pasts.Load() != 1 {
			t.Fatalf("past ran %d times", pasts.Load())
		}
	})
}

// past runs once Warren has answered, before the copy starts, not when
// Incoming returns.
func TestIncomingCallsPastRightAfterTheAnswer(t *testing.T) {
	nc, far := tcpPair(t)
	closeWrite(t, far) // the copy of the far side has nothing to carry
	sock := channelServer(t, func(c net.Conn, _ *http.Request) {
		_, _ = io.WriteString(c, answer101+"\r\n")
		c.Close() // and Warren's side ends at once, so the copy ends at once
	})
	var calls atomic.Int32
	var closedAlready atomic.Bool
	done := incoming(context.Background(), &Client{Socket: sock}, nc, func() {
		calls.Add(1)
		_, err := conntest.DrainNow(far)
		closedAlready.Store(errors.Is(err, io.EOF))
	})
	testwait.Closed(t, done, "Incoming to return")
	if calls.Load() != 1 {
		t.Fatalf("past ran %d times", calls.Load())
	}
	if closedAlready.Load() {
		t.Fatal("past ran after the copy had ended: the slot was held for the whole channel")
	}
}

// What Warren sends right behind its answer (the ask) is read by the hand
// over, not lost with the answer's buffer.
func TestIncomingTakesTheAskBehindTheAnswer(t *testing.T) {
	nc, _ := tcpPair(t)
	result := make(chan error, 1)
	sock := channelServer(t, func(c net.Conn, _ *http.Request) {
		defer c.Close()
		_, err := io.WriteString(c, answer101+handover.Header+": "+handover.Value+"\r\n\r\n"+"A")
		if err == nil {
			var got net.Conn
			if got, err = handover.Receive(c, time.Now().Add(testwait.Timeout())); err == nil { // testwait:ok the receive's own deadline, as a safety net
				got.Close()
				err = handover.WriteAck(c)
			}
		}
		result <- err
	})
	cl := &Client{Socket: sock, handoverWait: 100 * time.Millisecond} // testwait:ok the wait that would end a lost ask, shortened
	done := incoming(context.Background(), cl, nc, nil)
	if err, _ := testwait.Recv(t, result, "Warren's side"); err != nil {
		t.Fatalf("the plugin did not answer the ask that came with the answer: %v", err)
	}
	testwait.Closed(t, done, "Incoming to return")
}

// After a hand over, Incoming has closed both its connection to Warren and
// its copy of the socket by the time it returns.
func TestIncomingClosesBothAfterTheHandOver(t *testing.T) {
	nc, far := tcpPair(t)
	type held struct{ warren, got net.Conn }
	have := make(chan held, 1)
	acked := make(chan error, 1)
	sock := channelServer(t, func(c net.Conn, _ *http.Request) {
		_, err := io.WriteString(c, answer101+handover.Header+": "+handover.Value+"\r\n\r\n")
		if err == nil {
			err = handover.WriteAsk(c)
		}
		var got net.Conn
		if err == nil {
			got, err = handover.Receive(c, time.Now().Add(testwait.Timeout())) // testwait:ok the receive's own deadline, as a safety net
		}
		if err == nil {
			err = handover.WriteAck(c)
		}
		have <- held{c, got}
		acked <- err
	})
	done := incoming(context.Background(), &Client{Socket: sock}, nc, nil)
	h, _ := testwait.Recv(t, have, "the hand over")
	defer h.got.Close()
	if err, _ := testwait.Recv(t, acked, "the acknowledgement"); err != nil {
		t.Fatal(err)
	}
	testwait.Closed(t, done, "Incoming to return")
	wantClosed(t, h.warren, "Incoming's connection to Warren")
	if !closed(nc) {
		t.Fatal("Incoming kept its copy of the socket")
	}
	// Warren's copy still carries the connection: the plugin's close did not shut the socket down.
	if _, err := h.got.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 1)
	if _, err := io.ReadFull(far, b); err != nil || b[0] != 'x' {
		t.Fatalf("far end read %q, %v", b, err)
	}
}

// Cancelling ctx ends Incoming whether Warren is silent, or the channel is
// being copied.
func TestIncomingEndsWhenItsContextDoes(t *testing.T) {
	t.Run("Warren is silent", func(t *testing.T) {
		nc, far := tcpPair(t)
		warrens := make(chan net.Conn, 1)
		sock := channelServer(t, func(c net.Conn, _ *http.Request) { warrens <- c })
		ctx, cancel := context.WithCancel(context.Background())
		done := incoming(ctx, &Client{Socket: sock}, nc, nil)
		w, _ := testwait.Recv(t, warrens, "Warren's connection")
		cancel()
		testwait.Closed(t, done, "Incoming to return")
		wantClosed(t, w, "Incoming's connection to Warren")
		wantClosed(t, far, "the connection Incoming was given")
	})
	t.Run("copying", func(t *testing.T) {
		nc, far := tcpPair(t)
		warrens := make(chan net.Conn, 1)
		sock := channelServer(t, func(c net.Conn, _ *http.Request) {
			_, _ = io.WriteString(c, answer101+"\r\n")
			warrens <- c
		})
		ctx, cancel := context.WithCancel(context.Background())
		var answered = make(chan struct{})
		done := incoming(ctx, &Client{Socket: sock}, nc, func() { close(answered) })
		w, _ := testwait.Recv(t, warrens, "Warren's connection")
		testwait.Closed(t, answered, "the answer")
		cancel()
		testwait.Closed(t, done, "Incoming to return")
		wantClosed(t, w, "Incoming's connection to Warren")
		wantClosed(t, far, "the connection Incoming was given")
	})
}
