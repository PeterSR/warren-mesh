package peer

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/nodekey"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/conntest"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// authenticate runs the handshake on a raw connection that a test holds, as
// the Step it is in the code, and returns the connection's owner handle with
// the far side's key. On failure the connection is closed.
func authenticate(ctx context.Context, raw net.Conn, key *nodekey.Key, server bool) (*own.Conn, string, error) {
	c := own.Wrap(raw)
	var fp string
	err := c.Step(ctx, handshakeTimeout, func() error {
		var err error
		fp, err = handshake(c, key, server)
		return err
	})
	if err != nil {
		_ = c.Close()
		return nil, "", err
	}
	return c, fp, nil
}

// A dial whose far end never answers the handshake ends with its context and
// closes the channel it was given: the Step interrupts, the owner closes.
func TestConnectEndsWithItsContextInTheHandshakeAndClosesTheChannel(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	client, server := net.Pipe()
	defer server.Close()
	asked := make(chan struct{})
	link := linkFunc(func(context.Context, string) (*own.Conn, error) {
		close(asked)
		return own.Wrap(client), nil
	})
	ctx, cancel := context.WithCancel(b.ctx)
	res := make(chan error, 1)
	go func() {
		_, err := b.n.Connect(ctx, link, a.name, a.fp())
		res <- err
	}()
	testwait.Closed(t, asked, "Connect to dial")
	cancel()
	if err, _ := testwait.Recv(t, res, "Connect to end"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Connect = %v, want context.Canceled", err)
	}
	// The far end sees the channel closed, not left open.
	done := make(chan error, 1)
	go func() { _, err := server.Read(make([]byte, 1)); done <- err }()
	if err, _ := testwait.Recv(t, done, "the far end to see the close"); err == nil {
		t.Fatal("the channel was left open")
	}
}

// firstWrite puts head in front of the first thing written to it, so that the
// TLS client's hello arrives in the same read as the request that a link
// plugin forwards.
type firstWrite struct {
	net.Conn
	once sync.Once
	head string
}

func (f *firstWrite) Write(b []byte) (int, error) {
	first := false
	f.once.Do(func() { first = true })
	if !first {
		return f.Conn.Write(b)
	}
	// One write, so that the reader's first read takes both.
	n, err := f.Conn.Write(append([]byte(f.head), b...))
	return max(n-len(f.head), 0), err
}

// A link plugin may send the dialer's ClientHello right behind the request
// that opens the channel, without waiting for the 101. The bytes that the
// request's reader took past the head are put back, and the handshake must
// still read them first.
func TestHandshakeReadsAClientHelloPipelinedBehindTheRequest(t *testing.T) {
	serverKey, clientKey := key(t), key(t)
	client, server := net.Pipe()
	defer client.Close()
	const head = "POST /v1/link/channels HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n"
	got := make(chan string, 1)
	go func() {
		tc := tls.Client(&firstWrite{Conn: client, head: head}, clientKey.TLSConfig(false))
		if err := tc.Handshake(); err != nil {
			got <- "client: " + err.Error()
			return
		}
		got <- "ok"
	}()
	c := own.Wrap(server)
	defer c.Close()
	br := bufio.NewReader(c)
	req, err := http.ReadRequest(br)
	must(t, err)
	if !strings.HasSuffix(req.URL.Path, "/channels") {
		t.Fatalf("read %v", req.URL)
	}
	c.Unread(br)
	if c.Buffered() == 0 {
		t.Fatal("the hello was not read with the head; the test does not pipeline")
	}
	var fp string
	err = c.Step(context.Background(), handshakeTimeout, func() error {
		var err error
		fp, err = handshake(c, serverKey, true)
		return err
	})
	must(t, err)
	if fp != clientKey.Fingerprint() {
		t.Fatalf("authenticated %q, want the client's key", fp)
	}
	if r, _ := testwait.Recv(t, got, "the client's handshake"); r != "ok" {
		t.Fatal(r)
	}
}

// gateWrites holds the server's writes once the node has an inbound session
// from key, until the node's context ends: the 101 that follows the
// session's creation is then written only after the cancel.
type gateWrites struct {
	net.Conn
	held func() bool
	ctx  context.Context
	late bool // the held write is delivered, and returns only once the context has ended
}

func (g *gateWrites) Write(b []byte) (int, error) {
	if g.held() {
		if g.late {
			n, err := g.Conn.Write(b)
			<-g.ctx.Done()
			return n, err
		}
		<-g.ctx.Done()
	}
	return g.Conn.Write(b)
}

// The context ends after the session kept the connection but before the
// answer's Step returned. Incoming must not start the session, the session
// must be gone, and the connection closed.
func TestCancelAfterTheSessionKeptTheConnectionStartsNothing(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	ctx, cancel := context.WithCancel(a.ctx)
	defer cancel()
	var ended sync.WaitGroup
	var spawnedAtKeep int64
	link := linkFunc(func(context.Context, string) (*own.Conn, error) {
		client, server := net.Pipe()
		gated := &gateWrites{Conn: server, ctx: ctx, held: func() bool { return a.hasSession(b.fp(), true) }}
		ended.Add(1)
		go func() {
			defer ended.Done()
			a.n.Incoming(ctx, own.Wrap(gated), "test-route", nil)
		}()
		return own.Wrap(client), nil
	})
	res := make(chan error, 1)
	go func() { _, err := b.n.Connect(b.ctx, link, a.name, a.fp()); res <- err }()
	testwait.For(t, "a's session to exist", func() bool { return a.hasSession(b.fp(), true) })
	spawnedAtKeep = a.n.spawned.Load()
	cancel()
	if err, _ := testwait.Recv(t, res, "Connect to end"); err == nil {
		t.Fatal("Connect succeeded over a channel whose answer was cancelled")
	}
	ended.Wait()
	testwait.For(t, "the session to be gone", func() bool { return !a.hasSession(b.fp(), true) })
	// Nothing was started: starting a session's server spawns its goroutine.
	if n := a.n.spawned.Load(); n != spawnedAtKeep {
		t.Fatalf("%d goroutines were spawned for a session whose answer was cancelled", n-spawnedAtKeep)
	}
}

// deaf hides the far end's goodbye: its reads wait for the test to end
// instead of reporting a close, so a session whose peer went away is closed
// only by what the session's own code does.
type deaf struct {
	net.Conn
	release <-chan struct{}
}

func (d *deaf) Read(b []byte) (int, error) {
	n, err := d.Conn.Read(b)
	if err == io.EOF || errors.Is(err, io.ErrClosedPipe) {
		<-d.release
	}
	return n, err
}

// The context ends after the session kept the reverse pipe and the answer was
// written, but before the reverse answer's Step returned. The answerer must close the session: its
// parent stays open here (the opener's goodbye never reaches it), so nothing
// else would.
func TestCancelAfterTheSessionKeptTheReverseClosesTheSession(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	ctx, cancel := context.WithCancel(a.ctx)
	defer cancel()
	release := make(chan struct{})
	defer close(release)
	var dials atomic.Int32
	reverseEnded := make(chan struct{})
	reverseKept := func() bool {
		a.n.mu.Lock()
		defer a.n.mu.Unlock()
		s := a.n.sessions[sessionKey{b.fp(), true}]
		return s != nil && s.reverse != nil
	}
	link := linkFunc(func(context.Context, string) (*own.Conn, error) {
		client, server := net.Pipe()
		if dials.Add(1) == 1 { // the parent
			go func() {
				a.n.Incoming(a.ctx, own.Wrap(&deaf{Conn: server, release: release}), "test-route", nil)
			}()
			return own.Wrap(client), nil
		}
		gated := &gateWrites{Conn: server, ctx: ctx, held: reverseKept, late: true}
		go func() {
			defer close(reverseEnded)
			a.n.Incoming(ctx, own.Wrap(gated), "test-route", nil)
		}()
		return own.Wrap(client), nil
	})
	res := make(chan error, 1)
	go func() { _, err := b.n.Connect(b.ctx, link, a.name, a.fp()); res <- err }()
	testwait.For(t, "a to keep the reverse pipe", reverseKept)
	cancel()
	testwait.Recv(t, res, "Connect to end")
	testwait.Closed(t, reverseEnded, "the cancelled reverse answer to end")
	// Closed by the answer itself before it returned, not later by anything else.
	if a.hasSession(b.fp(), true) {
		t.Fatal("the session outlived the cancelled reverse answer")
	}
}

// A join's answer is a Step of its own: when the context ends while the
// admission is still deciding, the joiner's channel is closed at once rather
// than at the end of the decision.
func TestCancelDuringAJoinAnswerClosesTheChannel(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	asked := make(chan struct{})
	release := make(chan struct{})
	a.n.admit = func(context.Context, JoinRequest) (string, error) {
		close(asked)
		<-release
		return "", errors.New("late")
	}
	ctx, cancel := context.WithCancel(a.ctx)
	defer cancel()
	ended := make(chan struct{})
	link := linkFunc(func(context.Context, string) (*own.Conn, error) {
		client, server := conntest.SocketPair(t) // a socket: Interrupt shuts it down, where a pipe would not show it
		go func() {
			defer close(ended)
			a.n.Incoming(ctx, own.Wrap(server), "test-route", nil)
		}()
		return own.Wrap(client), nil
	})
	res := make(chan error, 1)
	go func() {
		res <- b.n.Join(b.ctx, link, a.name, a.fp(), a.e.State().Mesh, b.name, "admission-test", "")
	}()
	testwait.Closed(t, asked, "the admission to be asked")
	cancel()
	if err, _ := testwait.Recv(t, res, "the join to end while the admission still decides"); err == nil {
		t.Fatal("Join succeeded")
	}
	close(release)
	testwait.Closed(t, ended, "Incoming to end")
}
