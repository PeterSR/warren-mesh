package link

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/handover"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/conntest"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testfd"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func TestSetRoutesKeepsSelfFromUpdate(t *testing.T) {
	c := &Client{Self: Self{Name: "a", Address: "x"}}
	c.Update(Self{Name: "b", Address: "y"}, nil)
	c.SetRoutes([]Route{{Address: "r"}})
	self, rs, ok := c.state()
	if !ok || self.Name != "b" || self.Address != "y" || len(rs) != 1 {
		t.Errorf("self %v routes %v ok %v: SetRoutes reverted the self set by Update", self, rs, ok)
	}
	d := &Client{Self: Self{Name: "a", Address: "x"}}
	d.SetRoutes([]Route{{Address: "r"}})
	if self, _, _ := d.state(); self.Name != "a" {
		t.Errorf("without an Update the initial self stays: %v", self)
	}
}

type networkFunc func(context.Context, string) (net.Conn, error)

func (f networkFunc) Dial(ctx context.Context, address string) (net.Conn, error) {
	return f(ctx, address)
}

func TestConnectKeepsOpaqueSSHAddress(t *testing.T) {
	address := "user@[2001:db8::1]"
	dialed := make(chan string, 1)
	c := &Client{Net: networkFunc(func(_ context.Context, address string) (net.Conn, error) {
		dialed <- address
		return nil, errors.New("test dial failure")
	})}
	local, plugin := net.Pipe()
	defer local.Close()
	go c.connect(context.Background(), own.Wrap(plugin))
	if _, err := fmt.Fprintf(local, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", address, address); err != nil {
		t.Fatal(err)
	}
	res, err := http.ReadResponse(bufio.NewReader(local), &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 502 {
		t.Fatalf("unexpected status %d", res.StatusCode)
	}
	select {
	case got := <-dialed:
		if got != address {
			t.Fatalf("dialed %q, want %q", got, address)
		}
	default:
		t.Fatal("address did not reach the link")
	}
}

// Warren counts a routes request as held before its 200 reaches the client.
// A peer's connection arriving in that gap must still be offered to Warren,
// which decides whether the link is up; the client has not seen the 200 yet.
func TestIncomingLeavesUpCheckToWarren(t *testing.T) {
	dir, err := os.MkdirTemp("", "lk")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	sock := filepath.Join(dir, "link.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan net.Conn, 1)
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/link/channels" {
			http.NotFound(w, r)
			return
		}
		c, err := upgrade.Accept(w, r, "warren-channel", nil)
		if err == nil {
			got <- c
		}
	})}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()

	c := &Client{Socket: sock}
	if c.Up() {
		t.Fatal("client up without a routes request")
	}
	peer, nc := net.Pipe()
	defer peer.Close()
	go c.Incoming(context.Background(), nc, "peer:1", nil)
	wc, _ := testwait.Recv(t, got, "the connection reaching Warren")
	defer wc.Close()
	go func() { _, _ = peer.Write([]byte("hi")) }()
	_ = wc.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on the read, the bytes are already written
	buf := make([]byte, 2)
	if _, err := io.ReadFull(wc, buf); err != nil || string(buf) != "hi" {
		t.Fatalf("read %q, %v", buf, err)
	}
}

// tcpPair is a connected pair of TCP connections on loopback.
func tcpPair(t *testing.T) (a, b net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	a, err = net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	b, err = ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close(); b.Close() })
	return a, b
}

// unixListener listens on a fresh unix socket.
func unixListener(t *testing.T) net.Listener {
	t.Helper()
	dir, err := os.MkdirTemp("", "lk")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	ln, err := net.Listen("unix", filepath.Join(dir, "s"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	return ln
}

// A Warren that does not confirm the hand over (an older one) gets the
// bytes copied as before, although the plugin offered the TCP connection.
func TestIncomingCopiesWhenWarrenDoesNotConfirm(t *testing.T) {
	ln := unixListener(t)
	got := make(chan net.Conn, 1)
	offered := make(chan string, 1)
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		offered <- r.Header.Get(handover.Header)
		c, err := upgrade.Accept(w, r, "warren-channel", nil)
		if err == nil {
			got <- c
		}
	})}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()

	far, mine := tcpPair(t)
	c := &Client{Socket: ln.Addr().String()}
	go c.Incoming(context.Background(), mine, "peer:1", nil)
	if o, _ := testwait.Recv(t, offered, "the channel request"); o != handover.Value {
		t.Fatalf("plugin did not offer the TCP connection: %q", o)
	}
	wc, _ := testwait.Recv(t, got, "the connection reaching Warren")
	defer wc.Close()
	go func() { _, _ = far.Write([]byte("hi")) }()
	_ = wc.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on the read, the bytes are already written
	buf := make([]byte, 2)
	if _, err := io.ReadFull(wc, buf); err != nil || string(buf) != "hi" {
		t.Fatalf("read %q, %v", buf, err)
	}
}

// A CONNECT without the hand over header (an older Warren) gets a plain 200
// and the bytes copied, although the dialed connection could be handed over.
func TestConnectCopiesWhenWarrenDoesNotAsk(t *testing.T) {
	echo, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer echo.Close()
	go func() {
		c, err := echo.Accept()
		if err == nil {
			io.Copy(c, c)
			c.Close()
		}
	}()
	ln := unixListener(t)
	cl := &Client{Net: networkFunc(func(ctx context.Context, address string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", address)
	})}
	go func() {
		wc, err := ln.Accept()
		if err == nil {
			cl.connect(context.Background(), own.Wrap(wc))
		}
	}()
	c, err := net.Dial("unix", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	a := echo.Addr().String()
	fmt.Fprintf(c, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", a, a)
	br := bufio.NewReader(c)
	res, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != 200 || res.Header.Get(handover.Header) != "" {
		t.Fatalf("status %d, hand over %q: want a plain 200", res.StatusCode, res.Header.Get(handover.Header))
	}
	c.Write([]byte("ping"))
	buf := make([]byte, 4)
	_ = c.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on the read, the echo answers at once
	if _, err := io.ReadFull(br, buf); err != nil || string(buf) != "ping" {
		t.Fatalf("%q %v", buf, err)
	}
}

// confirmAll answers a channel request as a Warren that takes the hand over.
func confirmAll(*own.Conn) http.Header {
	return http.Header{handover.Header: {handover.Value}}
}

// warrenSide serves link.sock as a Warren: the handler gets the connection
// of each channel request, answered with 101 and, if confirm, the hand over
// confirmed. Its result goes to the returned channel.
func warrenSide(t *testing.T, confirm bool, steps func(c net.Conn) error) (sock string, result chan error) {
	t.Helper()
	ln := unixListener(t)
	result = make(chan error, 1)
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		extra := func(*own.Conn) http.Header { return nil }
		if confirm {
			extra = confirmAll
		}
		c, err := upgrade.Accept(w, r, "warren-channel", extra)
		if err != nil {
			result <- err
			return
		}
		defer c.Close()
		result <- steps(c)
	})}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { srv.Close() })
	return ln.Addr().String(), result
}

// closed reports whether c has been closed by its owner.
func closed(c net.Conn) bool { return c.SetDeadline(time.Time{}) != nil }

// The plugin offers the connection with the channel request, hands it over
// when Warren asks, and keeps its own copy until Warren acknowledges.
func TestIncomingHandsOverAndKeepsItsCopyUntilAcknowledged(t *testing.T) {
	far, mine := tcpPair(t)
	haveSocket := make(chan net.Conn, 1)
	acknowledge := make(chan struct{})
	sock, result := warrenSide(t, true, func(c net.Conn) error {
		if err := handover.WriteAsk(c); err != nil {
			return err
		}
		got, err := handover.Receive(c, time.Now().Add(testwait.Timeout())) // testwait:ok the receive's own deadline, as a safety net
		if err != nil {
			return err
		}
		haveSocket <- got
		<-acknowledge
		return handover.WriteAck(c)
	})
	done := make(chan struct{})
	cl := &Client{Socket: sock}
	go func() { cl.Incoming(context.Background(), mine, "peer:1", nil); close(done) }()
	got, _ := testwait.Recv(t, haveSocket, "Warren to hold the socket")
	defer got.Close()
	// Warren holds the socket, has not acknowledged: the plugin's copy is open.
	testwait.For(t, "the plugin to wait for the acknowledgement", func() bool { return conntest.Parked("handover.ReadAck(") || closed(mine) })
	if closed(mine) {
		t.Fatal("the plugin closed its copy before the acknowledgement")
	}
	close(acknowledge)
	if err, _ := testwait.Recv(t, result, "Warren's side"); err != nil {
		t.Fatal(err)
	}
	testwait.Closed(t, done, "Incoming to return")
	if !closed(mine) {
		t.Fatal("the plugin kept its copy after the acknowledgement")
	}
	if _, err := got.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 4)
	_ = far.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on the read, the bytes are written
	if _, err := io.ReadFull(far, b); err != nil || string(b) != "ping" {
		t.Fatalf("far end read %q %v", b, err)
	}
}

// A Warren that confirms and then never asks, or never acknowledges, or
// asks wrongly, does not keep the plugin's connection: it closes after its
// wait, and the channel is over.
func TestIncomingEndsWhenWarrenBreaksTheExchange(t *testing.T) {
	cases := []struct {
		name  string
		steps func(c net.Conn, stop <-chan struct{}) error
	}{
		{"never asks", func(c net.Conn, stop <-chan struct{}) error { <-stop; return nil }},
		{"asks with the wrong byte", func(c net.Conn, stop <-chan struct{}) error {
			_, err := c.Write([]byte("?"))
			<-stop
			return err
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, mine := tcpPair(t)
			stop := make(chan struct{})
			sock, result := warrenSide(t, true, func(c net.Conn) error { return tc.steps(c, stop) })
			cl := &Client{Socket: sock, handoverWait: 100 * time.Millisecond} // testwait:ok the wait under test, shortened
			done := make(chan struct{})
			go func() { cl.Incoming(context.Background(), mine, "peer:1", nil); close(done) }()
			testwait.Closed(t, done, "Incoming to give up")
			if !closed(mine) {
				t.Fatal("the plugin kept its connection")
			}
			close(stop)
			if err, _ := testwait.Recv(t, result, "Warren's side"); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A Warren that takes the socket and never acknowledges does not keep the
// plugin's copy either. The ask comes with the answer, so no short wait gates
// a step that has to succeed.
func TestIncomingEndsWhenWarrenNeverAcknowledges(t *testing.T) {
	_, mine := tcpPair(t)
	stop := make(chan struct{})
	result := make(chan error, 1)
	sock := channelServer(t, func(c net.Conn, _ *http.Request) {
		_, err := io.WriteString(c, answer101+handover.Header+": "+handover.Value+"\r\n\r\n"+"A")
		if err == nil {
			var got net.Conn
			if got, err = handover.Receive(c, time.Now().Add(testwait.Timeout())); err == nil { // testwait:ok the receive's own deadline, as a safety net
				defer got.Close()
				<-stop
			}
		}
		result <- err
	})
	cl := &Client{Socket: sock, handoverWait: 100 * time.Millisecond} // testwait:ok the wait under test, shortened
	done := make(chan struct{})
	go func() { cl.Incoming(context.Background(), mine, "peer:1", nil); close(done) }()
	testwait.Closed(t, done, "Incoming to give up")
	if !closed(mine) {
		t.Fatal("the plugin kept its connection")
	}
	close(stop)
	if err, _ := testwait.Recv(t, result, "Warren's side"); err != nil {
		t.Fatal(err)
	}
}

// A descriptor Warren attaches to its answer is discarded by the plugin's
// plain reads, and the channel goes on as a copy.
func TestIncomingDiscardsADescriptorOnTheAnswer(t *testing.T) {
	ln := unixListener(t)
	sent := testfd.NewSentinel(t)
	asked := make(chan net.Conn, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		if _, err := http.ReadRequest(bufio.NewReader(c)); err != nil {
			c.Close()
			return
		}
		asked <- c
	}()
	far, mine := tcpPair(t)
	past := make(chan struct{})
	cl := &Client{Socket: ln.Addr().String()}
	done := make(chan struct{})
	go func() {
		defer close(done)
		cl.Incoming(context.Background(), mine, "peer:1", func() {
			select {
			case <-past:
			default:
				close(past)
			}
		})
	}()
	c, _ := testwait.Recv(t, asked, "the channel request")
	defer c.Close()
	testfd.Attach(t, c, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: warren-channel\r\n\r\n", sent.File)
	testwait.Closed(t, past, "the 101 to be read")
	sent.Release()
	sent.WantGone(t)
	// Warren and the far end both end the channel, and the copy with it.
	c.Close()
	far.Close()
	testwait.Closed(t, done, "Incoming to return")
}

// Warren dials through the plugin and asks for the connection: the plugin
// confirms, hands it over when asked and keeps its copy until the
// acknowledgement. The exchange runs on real TCP.
func TestConnectHandsOverAndKeepsItsCopyUntilAcknowledged(t *testing.T) {
	echo, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer echo.Close()
	go func() {
		c, err := echo.Accept()
		if err == nil {
			io.Copy(c, c)
			c.Close()
		}
	}()
	dialed := make(chan net.Conn, 1)
	ln := unixListener(t)
	cl := &Client{Net: networkFunc(func(ctx context.Context, address string) (net.Conn, error) {
		var d net.Dialer
		c, err := d.DialContext(ctx, "tcp", address)
		if err == nil {
			dialed <- c
		}
		return c, err
	})}
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		wc, err := ln.Accept()
		if err == nil {
			cl.connect(context.Background(), own.Wrap(wc))
		}
	}()
	c, err := net.Dial("unix", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	a := echo.Addr().String()
	fmt.Fprintf(c, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n%s: %s\r\n\r\n", a, a, handover.Header, handover.Value)
	res, br, err := upgrade.ReadResponse(c, &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != 200 || res.Header.Get(handover.Header) != handover.Value {
		t.Fatalf("status %d, hand over %q: want a 200 that confirms", res.StatusCode, res.Header.Get(handover.Header))
	}
	if br.Buffered() != 0 {
		t.Fatal("the plugin wrote past its answer before it was asked")
	}
	mine, _ := testwait.Recv(t, dialed, "the plugin's dialed connection")
	testwait.For(t, "the plugin to wait for the ask", func() bool { return conntest.Parked("handover.ReadAsk(") || closed(mine) })
	if closed(mine) {
		t.Fatal("the plugin closed the connection before it was asked")
	}
	if err := handover.WriteAsk(c); err != nil {
		t.Fatal(err)
	}
	got, err := handover.Receive(c, time.Now().Add(testwait.Timeout())) // testwait:ok the receive's own deadline, as a safety net
	if err != nil {
		t.Fatal(err)
	}
	defer got.Close()
	testwait.For(t, "the plugin to wait for the acknowledgement", func() bool { return conntest.Parked("handover.ReadAck(") || closed(mine) })
	if closed(mine) {
		t.Fatal("the plugin closed its copy before the acknowledgement")
	}
	if err := handover.WriteAck(c); err != nil {
		t.Fatal(err)
	}
	testwait.Closed(t, ended, "connect to return")
	if !closed(mine) {
		t.Fatal("the plugin kept its copy after the acknowledgement")
	}
	wantClosed(t, c, "the plugin's connection to Warren")
	if _, err := got.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4)
	_ = got.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on the read, the echo answers at once
	if _, err := io.ReadFull(got, buf); err != nil || string(buf) != "ping" {
		t.Fatalf("%q %v", buf, err)
	}
}

// A plugin that is asked for the connection but cannot hand it over (the
// dialed connection is not a socket) answers a plain 200 and copies.
func TestConnectCopiesWhenItCannotHandOver(t *testing.T) {
	ln := unixListener(t)
	pluginEnd, far := net.Pipe()
	defer far.Close()
	go func() { io.Copy(far, far); far.Close() }()
	cl := &Client{Net: networkFunc(func(ctx context.Context, address string) (net.Conn, error) { return pluginEnd, nil })}
	go func() {
		wc, err := ln.Accept()
		if err == nil {
			cl.connect(context.Background(), own.Wrap(wc))
		}
	}()
	c, err := net.Dial("unix", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	fmt.Fprintf(c, "CONNECT x:1 HTTP/1.1\r\nHost: x:1\r\n%s: %s\r\n\r\n", handover.Header, handover.Value)
	br := bufio.NewReader(c)
	res, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != 200 || res.Header.Get(handover.Header) != "" {
		t.Fatalf("status %d, hand over %q: want a plain 200", res.StatusCode, res.Header.Get(handover.Header))
	}
	c.Write([]byte("ping"))
	buf := make([]byte, 4)
	_ = c.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on the read, the echo answers at once
	if _, err := io.ReadFull(br, buf); err != nil || string(buf) != "ping" {
		t.Fatalf("%q %v", buf, err)
	}
}

// A Warren that confirms a CONNECT's hand over never reached (it never
// asks) does not hold the plugin: it closes the dialed connection after its
// wait.
func TestConnectEndsWhenWarrenNeverAsks(t *testing.T) {
	echo, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer echo.Close()
	dialed := make(chan net.Conn, 1)
	ln := unixListener(t)
	cl := &Client{handoverWait: 100 * time.Millisecond, Net: networkFunc(func(ctx context.Context, address string) (net.Conn, error) { // testwait:ok the wait under test, shortened
		var d net.Dialer
		c, err := d.DialContext(ctx, "tcp", address)
		if err == nil {
			dialed <- c
		}
		return c, err
	})}
	ended := make(chan struct{})
	go func() {
		wc, err := ln.Accept()
		if err == nil {
			cl.connect(context.Background(), own.Wrap(wc))
		}
		close(ended)
	}()
	c, err := net.Dial("unix", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	a := echo.Addr().String()
	fmt.Fprintf(c, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n%s: %s\r\n\r\n", a, a, handover.Header, handover.Value)
	mine, _ := testwait.Recv(t, dialed, "the plugin's dialed connection")
	testwait.Closed(t, ended, "the plugin to give up")
	if !closed(mine) {
		t.Fatal("the plugin kept the dialed connection")
	}
}
