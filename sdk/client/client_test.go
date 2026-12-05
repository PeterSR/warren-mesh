package client_test

import (
	"bufio"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/conntest"
	"github.com/warren-mesh/warren-mesh/internal/mesh"
	"github.com/warren-mesh/warren-mesh/internal/svc"
	"github.com/warren-mesh/warren-mesh/internal/testwait"
	"github.com/warren-mesh/warren-mesh/sdk/client"
	"github.com/warren-mesh/warren-mesh/sdk/link"
	"github.com/warren-mesh/warren-mesh/sdk/link/tcplink"
	"github.com/warren-mesh/warren-mesh/sdk/selector"
)

type node struct {
	*mesh.Node
	link *tcplink.Link
	reg  *svc.Registry
	rt   string
}

func start(t *testing.T, ctx context.Context, name string) *node {
	root, _ := os.MkdirTemp("/tmp", "wc")
	t.Cleanup(func() { os.RemoveAll(root) })
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	rt := filepath.Join(root, "r")
	n, err := mesh.Open(mesh.Config{StateDir: filepath.Join(root, "s"), RuntimeDir: rt, Log: log})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.Close() })
	sock, _ := n.AddLink(ctx, "tcp", "tcp", svc.ProgramDir(rt, "tcp"))
	l, _ := tcplink.Listen(ctx, sock, name, "127.0.0.1:0")
	go l.Run(ctx)
	go n.Run(ctx)
	reg := svc.New(svc.Config{Node: n, RuntimeDir: rt, Log: log})
	go reg.Run(ctx)
	return &node{Node: n, link: l, reg: reg, rt: rt}
}

func TestTwoServicesTalkAcrossNodes(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b := start(t, ctx, "laptop"), start(t, ctx, "server")
	a.link.Client.SetRoutes([]link.Route{{Name: "server", Address: b.link.Address()}})
	b.link.Client.SetRoutes([]link.Route{{Name: "laptop", Address: a.link.Address()}})
	testwait.For(t, "links", func() bool { _, u1 := a.Links()["tcp"].Up(); _, u2 := b.Links()["tcp"].Up(); return u1 && u2 })
	a.Init("laptop")
	code, err := a.Invite("", "tcp", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Join(ctx, mesh.JoinOptions{Code: &code}); err != nil {
		t.Fatal(err)
	}
	rules := selector.PeerRules{{Address: "notes@*"}}
	spec := svc.Spec{ID: "notes", Labels: map[string]string{"app": "notes"}, Protocols: []string{"notes/2"}, Allow: rules, Reach: rules}
	if err := a.reg.Add(spec); err != nil {
		t.Fatal(err)
	}
	if err := b.reg.Add(spec); err != nil {
		t.Fatal(err)
	}
	ca, _ := client.New(svc.ProgramDir(a.rt, "notes"))
	cb, _ := client.New(svc.ProgramDir(b.rt, "notes"))
	go ca.Present(ctx, nil)
	go cb.Present(ctx, nil)
	got := make(chan string, 1)
	go cb.Listen(ctx, func(s *client.Stream) {
		defer s.Close()
		line, _ := bufio.NewReader(s).ReadString('\n')
		got <- s.From + " " + s.Protocol + " " + line
		io.WriteString(s, "hi alice\n")
	})
	self, err := ca.Self(ctx)
	if err != nil || self.Node != "laptop" || self.Name != "notes" {
		t.Fatalf("self %+v %v", self, err)
	}
	testwait.For(t, "notes@server up", func() bool {
		ss, _, _ := ca.Find(ctx, client.Query{Selector: "app=notes", Node: "server"})
		return len(ss) == 1 && ss[0].Up
	})
	// The callee names the caller only once it knows that member's name
	// (docs/service-api.md, X-Warren-From); until then From carries the key.
	testwait.For(t, "server to know laptop's name", func() bool {
		ss, _, _ := cb.Find(ctx, client.Query{Selector: "app=notes", Node: "laptop"})
		return len(ss) == 1
	})
	s, err := ca.Dial(ctx, "notes@server", "notes/2")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	io.WriteString(s, "hi bob\n")
	reply, _ := bufio.NewReader(s).ReadString('\n')
	if g := <-got; g != "notes@laptop notes/2 hi bob\n" || reply != "hi alice\n" {
		t.Fatalf("got %q, reply %q", g, reply)
	}
	if _, err := ca.Dial(ctx, "notes@server", "nope/1"); err == nil {
		t.Fatal("unknown protocol accepted")
	}
}

// fake serves handler on a component dir's service.sock, like Warren would.
func fake(t *testing.T, h http.Handler) *client.Client {
	c, _ := fakeAt(t, h)
	return c
}

// fakeAt is fake that also says the path of the service.sock it serves.
func fakeAt(t *testing.T, h http.Handler) (*client.Client, string) {
	dir, _ := os.MkdirTemp("", "wf") // under TMPDIR, which is kept short for the socket path limit
	t.Cleanup(func() { os.RemoveAll(dir) })
	ln, err := net.Listen("unix", filepath.Join(dir, "service.sock"))
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: h}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	c, _ := client.New(dir)
	return c, filepath.Join(dir, "service.sock")
}

func TestPresentReturnsA4xx(t *testing.T) {
	c := fake(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(400)
		io.WriteString(w, `{"error":"bad-request","detail":"bad protocol"}`)
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := c.Present(ctx, []string{"x"})
	var e *client.Error
	if !errors.As(err, &e) || e.Status != 400 {
		t.Fatalf("got %v", err)
	}
}

func TestPresentRetriesA503(t *testing.T) {
	var n atomic.Int32
	c := fake(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) < 2 {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	if err := c.Present(ctx, nil); !errors.Is(err, context.DeadlineExceeded) || n.Load() < 2 {
		t.Fatalf("got %v after %d tries", err, n.Load())
	}
}

func TestDialHonoursCancelWithoutDeadline(t *testing.T) {
	arrived := make(chan struct{}, 1)
	c := fake(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { arrived <- struct{}{}; <-r.Context().Done() }))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// The cancel lands once the request is at the server, so Dial is inside
	// its step, waiting for an answer that never comes.
	go func() { <-arrived; cancel() }()
	done := make(chan error, 1)
	go func() { _, err := c.Dial(ctx, "x@y", ""); done <- err }()
	if err, _ := testwait.Recv(t, done, "Dial to honour cancellation"); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
}

func TestListenFuncRefuses(t *testing.T) {
	dir, _ := os.MkdirTemp("/tmp", "wl")
	t.Cleanup(func() { os.RemoveAll(dir) })
	c, _ := client.New(dir)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	handled := make(chan *client.Stream, 1)
	go c.ListenFunc(ctx, func(from, proto string) (int, string) {
		if from == "bad@x" {
			return 403, "not you"
		}
		return 0, ""
	}, func(s *client.Stream) { handled <- s })
	testwait.For(t, "in.sock", func() bool {
		_, err := os.Stat(filepath.Join(dir, client.DefaultInstance, "in.sock"))
		return err == nil
	})
	try := func(from string) (int, error) {
		conn, err := net.Dial("unix", filepath.Join(dir, client.DefaultInstance, "in.sock"))
		if err != nil {
			return 0, err
		}
		defer conn.Close()
		req, _ := http.NewRequest("POST", "http://warren/v1/stream", nil)
		req.Header.Set("X-Warren-From", from)
		req.Header.Set("X-Warren-Stream", "0123456789abcdef")
		req.Header.Set("Connection", "Upgrade")
		req.Header.Set("Upgrade", "warren-stream")
		req.Write(conn)
		resp, err := http.ReadResponse(bufio.NewReader(conn), req)
		if err != nil {
			return 0, err
		}
		return resp.StatusCode, nil
	}
	if st, err := try("bad@x"); err != nil || st != 403 {
		t.Fatalf("refused stream: %d %v", st, err)
	}
	if st, err := try("ok@x"); err != nil || st != 101 {
		t.Fatalf("accepted stream: %d %v", st, err)
	}
	s := <-handled
	defer s.Close()
	if s.From != "ok@x" || s.ID != "0123456789abcdef" {
		t.Fatalf("stream %+v", s)
	}
}

func TestRedial(t *testing.T) {
	var n atomic.Int32
	c := fake(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) > 3 {
			w.Header().Set("X-Warren-Error", "refused")
			w.WriteHeader(403)
			io.WriteString(w, `{"error":"refused","detail":"no"}`)
			return
		}
		hj, _, _ := http.NewResponseController(w).Hijack()
		io.WriteString(hj, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: warren-stream\r\n\r\n")
		hj.Close() // the stream is cut, as by a restart
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var used atomic.Int32
	err := c.Redial(ctx, "x@y", "", func(net.Conn) error { used.Add(1); return nil })
	var e *client.Error
	if !errors.As(err, &e) || e.Status != 403 || used.Load() != 3 {
		t.Fatalf("got %v after %d streams", err, used.Load())
	}
}

// hijacked answers a Dial with raw bytes on the hijacked connection. The
// connection goes to far, for the test to look at (and close); with
// closeAfter the server closes it right after its write.
func hijacked(t *testing.T, answer string, far chan<- net.Conn, closeAfter bool) *client.Client {
	c, _ := hijackedAt(t, answer, far, closeAfter)
	return c
}

// hijackedAt is hijacked that also says the path of the service socket.
func hijackedAt(t *testing.T, answer string, far chan<- net.Conn, closeAfter bool) (*client.Client, string) {
	return fakeAt(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hj, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			return
		}
		io.WriteString(hj, answer)
		if closeAfter {
			hj.Close()
		}
		if far != nil {
			far <- hj
		}
	}))
}

// Bytes the server sends in the same write as the 101 are the stream's
// first bytes. The server closes right after its write, so bytes the dial
// lost show at once as a short read.
func TestDialKeepsBytesBehind101(t *testing.T) {
	c := hijacked(t, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: warren-stream\r\n\r\nhello", nil, true)
	s, err := c.Dial(context.Background(), "x@y", "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	b := make([]byte, 5)
	if _, err := io.ReadFull(s, b); err != nil || string(b) != "hello" {
		t.Fatalf("read %q, %v", b, err)
	}
}

// A refused Dial closes its connection: by the time it returns, the far side
// has the end of the stream, not an open connection.
func TestDialRefusalCloses(t *testing.T) {
	far := make(chan net.Conn, 1)
	c := hijacked(t, "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nX-Warren-Error: refused\r\n\r\n", far, false)
	_, err := c.Dial(context.Background(), "x@y", "")
	var e *client.Error
	if !errors.As(err, &e) || e.Code != "refused" {
		t.Fatalf("got %v", err)
	}
	fc, _ := testwait.Recv(t, far, "the hijacked connection")
	defer fc.Close()
	_, err = conntest.DrainNow(fc)
	if errors.Is(err, errors.ErrUnsupported) {
		t.Skip("no non-blocking read here")
	}
	if err != io.EOF {
		t.Fatalf("far side after the refusal: %v, want EOF (the connection is still open)", err)
	}
}

// A 101 that does not switch to warren-stream is a refusal that Redial
// does not retry.
func TestDialBareUpgradeIsNotRetryable(t *testing.T) {
	var n atomic.Int32
	c := fake(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		hj, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			return
		}
		defer hj.Close()
		io.WriteString(hj, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\n\r\n")
	}))
	_, err := c.Dial(context.Background(), "x@y", "")
	var e *client.Error
	if !errors.As(err, &e) || e.Status != 101 || e.Code != "bad-upgrade" {
		t.Fatalf("got %v", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- c.Redial(context.Background(), "x@y", "", func(net.Conn) error { return nil })
	}()
	err, _ = testwait.Recv(t, done, "Redial to give up")
	if !errors.As(err, &e) || n.Load() != 2 {
		t.Fatalf("Redial: %v after %d opens", err, n.Load())
	}
}

// A refusal with no code of its own carries the status text, from every
// call alike.
func TestRefusalWithoutCodeIsTheStatusText(t *testing.T) {
	c := fake(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(502) }))
	_, err := c.Self(context.Background())
	var e *client.Error
	if !errors.As(err, &e) || e.Status != 502 || e.Code != "Bad Gateway" {
		t.Fatalf("Self: %v", err)
	}
	_, err = c.Dial(context.Background(), "x@y", "")
	if !errors.As(err, &e) || e.Status != 502 || e.Code != "Bad Gateway" {
		t.Fatalf("Dial: %v", err)
	}
}
