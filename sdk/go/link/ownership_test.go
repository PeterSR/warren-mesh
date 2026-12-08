package link

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/handover"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/conntest"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// These tests pin the ownership lines of link.go: each deferred close, each
// Unread and each early close of the plugin's own connection. They assert
// right after the function under test returns, on what the far side sees
// (conntest.DrainNow), so a missing close fails at once.

// wantClosed asserts that the far side of c sees the end of the connection,
// and returns what was queued before it. The close has happened when the
// function under test returns, but on macOS a TCP loopback peer learns of it a
// moment later, so the check waits (up to the usual bound) for it to show.
func wantClosed(t *testing.T, c net.Conn, what string) []byte {
	t.Helper()
	var all []byte
	testwait.For(t, what+": the connection to end", func() bool {
		b, err := conntest.DrainNow(c)
		all = append(all, b...)
		// An aborted copy resets the connection, which ends it as well.
		return errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET)
	})
	return all
}

// endOrData waits until the far side of c has either received a byte or seen
// the connection end, and returns what it got. For a check that nothing was
// delivered which must fail at once when something was, where wantClosed
// would wait on a connection that stays open.
func endOrData(t *testing.T, c net.Conn, what string) []byte {
	t.Helper()
	var all []byte
	testwait.For(t, what+": data or the end", func() bool {
		b, err := conntest.DrainNow(c)
		all = append(all, b...)
		return len(all) > 0 || errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET)
	})
	return all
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
	owned := own.Wrap(nc)
	cl := &Client{Net: networkFunc(func(context.Context, string) (net.Conn, error) { return owned, nil })}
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
	if err := owned.Close(); !errors.Is(err, own.ErrMoved) {
		t.Fatalf("the network's handle can still close the connection: %v", err)
	}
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
	cl := &Client{Socket: sock, handoverWait: time.Hour} // testwait:ok a hand over that works must not depend on how fast Warren answers; a lost ask ends by the receive deadline instead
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

// A stream the plugin got from a Warren client (an *own.Conn) is taken over
// by Incoming like any other connection, and the handle the plugin kept can
// no longer close it.
func TestIncomingTakesAConnectionThatIsOwnedAlready(t *testing.T) {
	nc, far := tcpPair(t)
	owned := own.Wrap(nc)
	sock := channelServer(t, func(c net.Conn, _ *http.Request) {
		_, _ = io.WriteString(c, answer101+"\r\nhi")
		c.Close()
	})
	done := incoming(context.Background(), &Client{Socket: sock}, owned, nil)
	got, err := io.ReadAll(far)
	if err != nil || string(got) != "hi" {
		t.Fatalf("the far end got %q, %v", got, err)
	}
	far.Close()
	testwait.Closed(t, done, "Incoming to return")
	if err := owned.Close(); !errors.Is(err, own.ErrMoved) {
		t.Fatalf("the plugin's handle can still close the connection: %v", err)
	}
}

// A cancel is answered with nothing, at whatever stage it lands.
func TestConnectAnswersNothingToACancel(t *testing.T) {
	t.Run("before the request", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		var dials atomic.Int32
		cl := &Client{Net: networkFunc(func(context.Context, string) (net.Conn, error) {
			dials.Add(1)
			return nil, errors.New("dial")
		})}
		// The request is queued before connect starts: it ends the connection
		// at once, and a write after that would race the close.
		plugin, warren := conntest.SocketPair(t)
		if _, err := io.WriteString(warren, connectHead("x:1", false)); err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() { defer close(done); cl.connect(ctx, own.Wrap(plugin)) }()
		testwait.Closed(t, done, "connect to return")
		if dials.Load() != 0 {
			t.Fatal("a request that was read after the cancel was dialed")
		}
		if got := wantClosed(t, warren, "after the cancel"); len(got) != 0 {
			t.Fatalf("a cancelled connect answered %q", got)
		}
	})
	for _, tc := range []struct {
		name    string
		handing bool
		dialed  bool // the dial returns a connection although the context ended
	}{
		{"during a dial that fails", false, false},
		{"during a dial that works", false, true},
		{"during a dial that works, hand over asked", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nc, far := tcpPair(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			cl := &Client{Net: networkFunc(func(context.Context, string) (net.Conn, error) {
				cancel()
				if tc.dialed {
					return nc, nil
				}
				return nil, context.Canceled
			})}
			warren, done := connectOn(ctx, t, cl)
			if _, err := io.WriteString(warren, connectHead("x:1", tc.handing)); err != nil {
				t.Fatal(err)
			}
			testwait.Closed(t, done, "connect to return")
			if got := wantClosed(t, warren, "after the cancel"); len(got) != 0 {
				t.Fatalf("a cancel during the dial was answered with %q", got)
			}
			if tc.dialed {
				wantClosed(t, far, "the dialed connection")
			}
		})
	}
}

// A request that does not arrive within the wait ends the connection without
// an answer (the step that ran out of time interrupted it, and the peer sent
// nothing to answer), where one that arrived and does not parse gets its 400.
func TestConnectGivesUpOnARequestThatNeverArrives(t *testing.T) {
	cl := &Client{requestWait: 50 * time.Millisecond} // testwait:ok the wait under test, shortened
	warren, done := connectOn(context.Background(), t, cl)
	testwait.Closed(t, done, "connect to give up")
	if got := wantClosed(t, warren, "after the wait"); len(got) != 0 {
		t.Fatalf("answered %q", got)
	}
}

// A cancel that lands before Warren answers is logged as one, and the answer
// that comes after it is not taken.
func TestIncomingLogsACancelAsACancel(t *testing.T) {
	nc, far := tcpPair(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sock := channelServer(t, func(c net.Conn, _ *http.Request) {
		cancel()
		_, _ = io.WriteString(c, answer101+"\r\n")
	})
	msgs := make(chan string, 16)
	cl := &Client{Socket: sock, Log: slog.New(recordHandler{msgs})}
	testwait.Closed(t, incoming(ctx, cl, nc, nil), "Incoming to return")
	wantClosed(t, far, "the connection Incoming was given")
	select {
	case m := <-msgs:
		if m != "channel cancelled" {
			t.Fatalf("logged %q", m)
		}
	default:
		t.Fatal("an answer that came after the cancel was taken")
	}
}

type recordHandler struct{ msgs chan string }

func (h recordHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h recordHandler) Handle(_ context.Context, r slog.Record) error {
	select {
	case h.msgs <- r.Message:
	default:
	}
	return nil
}
func (h recordHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h recordHandler) WithGroup(string) slog.Handler      { return h }

// A cancel while the plugin waits for the acknowledgement does not cut the
// wait short: nothing listens to the cancel during the wait, the plugin's
// connection to Warren and its copy stay open, and the acknowledgement still
// ends the exchange.
func TestConnectKeepsItsCopyThroughACancelUntilTheAck(t *testing.T) {
	ctx := newSyncCancelCtx()
	defer ctx.cancel()
	nc, far := tcpPair(t)
	cl := &Client{handoverWait: time.Hour, Net: networkFunc(func(context.Context, string) (net.Conn, error) { return nc, nil })} // testwait:ok the wait the cancel must not cut, lengthened
	warren, done := connectOn(ctx, t, cl)
	if _, err := io.WriteString(warren, connectHead("x:1", true)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := upgradeResponse(warren); err != nil {
		t.Fatal(err)
	}
	if err := handover.WriteAsk(warren); err != nil {
		t.Fatal(err)
	}
	// Warren has the socket, so the plugin is past Send: this test's own plugin
	// is the one that is waiting for the acknowledgement.
	got, err := handover.Receive(warren, time.Now().Add(testwait.Timeout())) // testwait:ok the receive's own deadline, as a safety net
	if err != nil {
		t.Fatal(err)
	}
	defer got.Close()
	testwait.For(t, "the plugin to wait for the acknowledgement", func() bool { return conntest.Parked("handover.ReadAck(") || closed(nc) })
	// Nothing listens to the cancel during the wait: a wait under the context
	// would have registered with it before it read.
	if n := ctx.registered(); n != 0 {
		t.Fatalf("%d functions listen to the cancel while the plugin waits for the acknowledgement", n)
	}
	ctx.cancel()
	// An interrupted connection would show as its end, here and now.
	if rest, err := conntest.DrainNow(warren); !errors.Is(err, syscall.EAGAIN) {
		t.Fatalf("the plugin's connection to Warren was cut by the cancel (%v, after %q)", err, rest)
	}
	if closed(nc) {
		t.Fatal("the plugin closed its copy on a cancel while the socket was in flight")
	}
	if err := handover.WriteAck(warren); err != nil {
		t.Fatalf("the acknowledgement was refused after a cancel: %v", err)
	}
	testwait.Closed(t, done, "connect to return")
	if !closed(nc) {
		t.Fatal("the plugin kept its copy after the acknowledgement")
	}
	if _, err := got.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 4)
	if _, err := io.ReadFull(far, b); err != nil || string(b) != "ping" {
		t.Fatalf("far end read %q, %v", b, err)
	}
}

// upgradeResponse reads the plugin's answer to a CONNECT.
func upgradeResponse(c net.Conn) (*http.Response, *bufio.Reader, error) {
	return upgrade.ReadResponse(c, &http.Request{Method: http.MethodConnect})
}

// syncCancelCtx is a context that records what registers with
// context.AfterFunc, so a test can ask whether anything listens to its cancel.
// Its cancel runs the registered functions, but context.AfterFunc hands the
// caller's function to a new goroutine, so a test must not assume that what the
// cancel interrupts is interrupted when it returns: it asserts the
// registration count instead. It hides its parent's channel, so that the
// standard library asks it, and not the parent, to register.
type syncCancelCtx struct {
	context.Context
	stop context.CancelFunc
	done chan struct{}
	mu   sync.Mutex
	fns  map[*func()]struct{}
	off  bool
}

func newSyncCancelCtx() *syncCancelCtx {
	parent, stop := context.WithCancel(context.Background())
	return &syncCancelCtx{Context: parent, stop: stop, done: make(chan struct{}), fns: map[*func()]struct{}{}}
}

func (c *syncCancelCtx) Done() <-chan struct{} { return c.done }

func (c *syncCancelCtx) AfterFunc(f func()) (stop func() bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.off {
		go f()
		return func() bool { return false }
	}
	k := &f
	c.fns[k] = struct{}{}
	return func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		_, ok := c.fns[k]
		delete(c.fns, k)
		return ok
	}
}

// registered is the number of functions that listen to the cancel now.
func (c *syncCancelCtx) registered() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.fns)
}

func (c *syncCancelCtx) cancel() {
	c.stop()
	c.mu.Lock()
	if c.off {
		c.mu.Unlock()
		return
	}
	c.off = true
	close(c.done)
	fns := c.fns
	c.fns = nil
	c.mu.Unlock()
	for f := range fns {
		(*f)()
	}
}

// The connection to Warren is closed before the plugin's copy of the socket,
// so that once the plugin lets go, a late acknowledgement can no longer
// succeed for a socket whose only other reference is gone (macOS drops its
// pending data then). The OnClose hook runs inside w's Close, between it and
// the copy's close.
func TestConnectClosesWarrenBeforeItsCopy(t *testing.T) {
	nc, far := tcpPair(t)
	defer far.Close()
	cl := &Client{handoverWait: time.Hour, Net: networkFunc(func(context.Context, string) (net.Conn, error) { return nc, nil })} // testwait:ok the wait is never reached, lengthened
	plugin, warren := conntest.SocketPair(t)
	w := own.Wrap(plugin)
	var copyOpen atomic.Int32 // 1: open when w closed, 2: already closed
	w.OnClose(func() {
		if closed(nc) {
			copyOpen.Store(2)
		} else {
			copyOpen.Store(1)
		}
	})
	done := make(chan struct{})
	go func() { defer close(done); cl.connect(context.Background(), w) }()
	if _, err := io.WriteString(warren, connectHead("x:1", true)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := upgradeResponse(warren); err != nil {
		t.Fatal(err)
	}
	if err := handover.WriteAsk(warren); err != nil {
		t.Fatal(err)
	}
	got, err := handover.Receive(warren, time.Now().Add(testwait.Timeout())) // testwait:ok the receive's own deadline, as a safety net
	if err != nil {
		t.Fatal(err)
	}
	defer got.Close()
	if err := handover.WriteAck(warren); err != nil {
		t.Fatal(err)
	}
	testwait.Closed(t, done, "connect to return")
	if copyOpen.Load() != 1 {
		t.Fatalf("the plugin's copy was closed before its connection to Warren (%d)", copyOpen.Load())
	}
}

// A failed answer leaves the handle the network kept moved, not closed through
// it, when the network returned an *own.Conn.
func TestConnectTakesAnOwnedConnectionWhenTheAnswerFails(t *testing.T) {
	nc, far := tcpPair(t)
	owned := own.Wrap(nc)
	var warren net.Conn
	cl := &Client{Net: networkFunc(func(context.Context, string) (net.Conn, error) {
		warren.Close() // Warren goes away while the plugin dials
		return owned, nil
	})}
	var done chan struct{}
	warren, done = connectOn(context.Background(), t, cl)
	if _, err := io.WriteString(warren, connectHead("x:1", false)); err != nil {
		t.Fatal(err)
	}
	testwait.Closed(t, done, "connect to return")
	wantClosed(t, far, "the dialed connection")
	if err := owned.Close(); !errors.Is(err, own.ErrMoved) {
		t.Fatalf("the network's handle was not taken over: %v", err)
	}
}

// Warren that writes more than the ask in one go does not get the socket:
// the descriptor never leaves, the exchange ends, and both ends are closed.
func TestIncomingSendsNothingWhenMoreThanTheAskArrives(t *testing.T) {
	nc, far := tcpPair(t)
	got := make(chan error, 1)
	sock := channelServer(t, func(c net.Conn, _ *http.Request) {
		_, err := io.WriteString(c, answer101+handover.Header+": "+handover.Value+"\r\n\r\n"+"AK")
		if err == nil {
			var s net.Conn
			if s, err = handover.Receive(c, time.Now().Add(testwait.Timeout())); err == nil { // testwait:ok the receive's own deadline, as a safety net
				s.Close()
			}
		}
		got <- err
	})
	cl := &Client{Socket: sock, handoverWait: time.Hour} // testwait:ok the wait is never reached, lengthened
	done := incoming(context.Background(), cl, nc, nil)
	if err, _ := testwait.Recv(t, got, "Warren's receive"); err == nil {
		t.Fatal("the socket was handed over although more than the ask had arrived")
	}
	testwait.Closed(t, done, "Incoming to return")
	wantClosed(t, far, "the connection Incoming was given")
}

// cancelAfterWrite is a connection that cancels a context once a write that
// starts with prefix went through, so a test can end the context at a point
// no hook reaches otherwise.
type cancelAfterWrite struct {
	net.Conn
	prefix string
	cancel context.CancelFunc
}

func (c *cancelAfterWrite) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if err == nil && strings.HasPrefix(string(p), c.prefix) {
		c.cancel()
	}
	return n, err
}

// A context that ended when the copying starts moves no byte: what Warren
// sent behind the request or the answer is not forwarded, and the far side
// of the dialed connection learns of a reset.
func TestACancelBeforeTheCopyMovesNothing(t *testing.T) {
	t.Run("connect", func(t *testing.T) {
		nc, far := tcpPair(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		cl := &Client{Net: networkFunc(func(context.Context, string) (net.Conn, error) { return nc, nil })}
		plugin, warren := conntest.SocketPair(t)
		// The ping is queued behind the request, so it is held back as read
		// ahead when the copying starts.
		if _, err := io.WriteString(warren, connectHead("x:1", false)+"ping"); err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			cl.connect(ctx, own.Wrap(&cancelAfterWrite{Conn: plugin, prefix: "HTTP/1.1 200", cancel: cancel}))
		}()
		if got := endOrData(t, far, "the dialed connection"); len(got) != 0 {
			t.Fatalf("the dialed connection was sent %q after the cancel", got)
		}
		testwait.Closed(t, done, "connect to return")
	})
	t.Run("incoming", func(t *testing.T) {
		nc, far := tcpPair(t)
		sock := channelServer(t, func(c net.Conn, _ *http.Request) {
			_, _ = io.WriteString(c, answer101+"\r\nping")
		})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		// past runs right after the answer, before the copying starts.
		done := incoming(ctx, &Client{Socket: sock}, nc, cancel)
		if got := endOrData(t, far, "the connection Incoming was given"); len(got) != 0 {
			t.Fatalf("the connection was sent %q after the cancel", got)
		}
		testwait.Closed(t, done, "Incoming to return")
	})
}
