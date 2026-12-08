package svc

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/mesh"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/go/link"
	"github.com/warren-mesh/warren-mesh/sdk/go/link/tcplink"
	"github.com/warren-mesh/warren-mesh/sdk/go/selector"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

type tnode struct {
	*mesh.Node
	link   *tcplink.Link
	reg    *Registry
	rt     string
	cancel context.CancelFunc
}

func quietLog() *slog.Logger {
	if os.Getenv("WARREN_TEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// startNode starts a node named name with a TCP link and the service layer.
func startNode(t testing.TB, name string) *tnode {
	t.Helper()
	root, err := os.MkdirTemp("", "wv")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	rt := filepath.Join(root, "r")
	n, err := mesh.Open(mesh.Config{StateDir: filepath.Join(root, "s"), RuntimeDir: rt, Log: quietLog().With("node", name)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.Close() })
	sock, err := n.AddLink(ctx, "tcp", "tcp", ProgramDir(rt, "tcp"))
	if err != nil {
		t.Fatal(err)
	}
	l, err := tcplink.Listen(ctx, sock, name, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go l.Run(ctx)
	go n.Run(ctx)
	reg := New(Config{Node: n, RuntimeDir: rt, Log: quietLog().With("node", name)})
	t.Cleanup(reg.Close)
	go reg.Run(ctx)
	return &tnode{Node: n, link: l, reg: reg, rt: rt, cancel: cancel}
}

func (a *tnode) sees(b ...*tnode) {
	var rs []link.Route
	for _, x := range b {
		rs = append(rs, link.Route{Name: x.link.Client.Self.Name, Address: x.link.Address()})
	}
	a.link.Client.SetRoutes(rs)
}

func waitLink(t testing.TB, n *tnode) {
	t.Helper()
	testwait.For(t, "link up", func() bool { _, up := n.Links()["tcp"].Up(); return up })
}

// pair makes two nodes in one mesh, connected.
func pair(t testing.TB, a, b string) (*tnode, *tnode) {
	t.Helper()
	n1, n2 := startNode(t, a), startNode(t, b)
	n1.sees(n2)
	n2.sees(n1)
	waitLink(t, n1)
	waitLink(t, n2)
	if err := n1.Init(a); err != nil {
		t.Fatal(err)
	}
	code, err := n1.Invite("", "tcp", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := n2.Join(context.Background(), mesh.JoinOptions{Code: &code}); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "channels", func() bool { return len(n1.PeersUp()) == 1 && len(n2.PeersUp()) == 1 })
	// A channel can be up before the other side's name has synced, and a
	// rule such as allow: a@laptop matches only a caller whose name is known.
	testwait.For(t, "names", func() bool {
		return n1.NameOf(n2.Self()) == b && n2.NameOf(n1.Self()) == a
	})
	return n1, n2
}

// single makes one node with its own mesh.
func single(t testing.TB, name string) *tnode {
	t.Helper()
	n := startNode(t, name)
	if err := n.Init(name); err != nil {
		t.Fatal(err)
	}
	return n
}

func (n *tnode) sock(id string) string { return filepath.Join(ProgramDir(n.rt, id), "service.sock") }
func (n *tnode) dir(id string) string  { return ProgramDir(n.rt, id) }

// waitDir waits until n sees address with up == up.
func waitDir(t testing.TB, n *tnode, address string, up bool) {
	t.Helper()
	testwait.For(t, address+" in the directory", func() bool {
		e, ok := n.reg.Lookup(address)
		return ok && e.Up == up
	})
}

// held is a service's open presence request.
type held struct {
	c net.Conn
}

func (h *held) close() { h.c.Close() }

// present opens a presence request on a service socket and waits for the 200.
func present(t testing.TB, n *tnode, id string, protocols ...string) *held {
	t.Helper()
	c, err := net.Dial("unix", n.sock(id))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(map[string]any{"protocols": protocols})
	fmt.Fprintf(c, "PUT /v1/service/presence HTTP/1.1\r\nHost: w\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", len(body), body)
	br := bufio.NewReader(c)
	line, err := br.ReadString('\n')
	if err != nil || !strings.Contains(line, "200") {
		t.Fatalf("presence: %q %v", line, err)
	}
	t.Cleanup(func() { c.Close() })
	return &held{c: c}
}

// inbound is what a service handler sees of a stream.
type inbound struct {
	From, To, Protocol, ID, Key, Verified string
}

// serveIn listens on the service's in.sock and answers every stream with 101
// and runs h; with refuse set it answers that status instead.
func serveIn(t testing.TB, n *tnode, id string, h func(in inbound, c net.Conn)) {
	t.Helper()
	serveInRaw(t, n, id, func(in inbound, _, c net.Conn) { h(in, c) })
}

// serveInRaw is serveIn whose handler also gets the accepted socket itself,
// for a test that acts on the descriptor.
func serveInRaw(t testing.TB, n *tnode, id string, h func(in inbound, raw, c net.Conn)) {
	t.Helper()
	ln, err := net.Listen("unix", filepath.Join(n.dir(id), Instance, "in.sock"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				br := bufio.NewReader(c)
				req, err := http.ReadRequest(br)
				if err != nil || req.Method != "POST" || req.URL.Path != "/v1/stream" {
					c.Close()
					return
				}
				fmt.Fprint(c, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: warren-stream\r\n\r\n")
				// The handler gets the bare connection unless bytes are buffered behind
				// the request, in which case an own.Conn that replays them first
				// (TestServeInRawReplaysBytesBehindTheRequest). The bare one keeps a
				// benchmark through this server measuring the daemon, not this server.
				var hc net.Conn = c
				if br.Buffered() > 0 {
					oc := own.Wrap(c) // own:ok a test server hands the connection to its handler
					oc.Unread(br)
					hc = oc
				}
				h(inbound{req.Header.Get(HeaderFrom), req.Header.Get(HeaderTo), req.Header.Get(HeaderProtocol), req.Header.Get(HeaderStream), req.Header.Get(HeaderCallerKey), req.Header.Get(HeaderVerified)}, c, hc)
			}()
		}
	}()
}

// echoAll reads until EOF (the peer's half-close), answers "echo:<data>" and closes.
func echoAll(seen chan<- inbound) func(inbound, net.Conn) {
	return func(in inbound, c net.Conn) {
		defer c.Close()
		if seen != nil {
			seen <- in
		}
		b, _ := io.ReadAll(c)
		_, _ = c.Write(append([]byte("echo:"), b...))
	}
}

// openStream opens a stream through a service socket.
func openStream(sock, to, proto string) (net.Conn, error) {
	c, err := net.Dial("unix", sock)
	if err != nil {
		return nil, err
	}
	req, _ := http.NewRequest("POST", "http://warren/v1/service/streams", nil)
	req.Header.Set(HeaderTo, to)
	req.Header.Set(HeaderProtocol, proto)
	oc := own.Wrap(c) // own:ok a test client owns the connection it dialed
	if _, err := upgrade.Dial(oc, req, "warren-stream"); err != nil {
		oc.Close()
		return nil, err
	}
	return oc, nil
}

// roundTrip sends msg, half-closes, and reads the answer to EOF.
func roundTrip(t testing.TB, c net.Conn, msg string) string {
	t.Helper()
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok deadline passed to product code, scaled
	if _, err := c.Write([]byte(msg)); err != nil {
		t.Fatal(err)
	}
	if err := closeWrite(c); err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(c)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func httpGetJSON(t testing.TB, sock, path string, v any) int {
	t.Helper()
	hc := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", sock)
	}}}
	resp, err := hc.Get("http://warren" + path)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if v != nil {
		_ = json.NewDecoder(resp.Body).Decode(v)
	}
	return resp.StatusCode
}

func bufioReader(r io.Reader) *bufio.Reader { return bufio.NewReader(r) }

// closeWrite half-closes c, or closes it when it cannot half close.
func closeWrite(c net.Conn) error {
	if cw, ok := c.(interface{ CloseWrite() error }); ok {
		if err := cw.CloseWrite(); !errors.Is(err, errors.ErrUnsupported) {
			return err
		}
	}
	return c.Close()
}

func rules(addresses ...string) selector.PeerRules {
	out := make(selector.PeerRules, 0, len(addresses))
	for _, address := range addresses {
		out = append(out, selector.PeerRule{Address: address})
	}
	return out
}

func publish(t *testing.T, n *tnode, kind, name string, spec any) *object.Version {
	t.Helper()
	raw, _ := json.Marshal(spec)
	group, _ := object.Group(kind)
	v, err := n.Engine().Publish(object.Object{APIVersion: group, Kind: kind, Spec: raw,
		Metadata: object.Metadata{Scope: n.Self(), Name: name}}, false)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// A client that sends bytes in the same write as the request, before the 101,
// has them delivered to the handler first: serveInRaw's buffered branch puts
// them back with Unread.
func TestServeInRawReplaysBytesBehindTheRequest(t *testing.T) {
	n := &tnode{rt: t.TempDir()}
	if err := os.MkdirAll(filepath.Join(n.dir("b"), Instance), 0o700); err != nil {
		t.Fatal(err)
	}
	got := make(chan string, 1)
	serveInRaw(t, n, "b", func(_ inbound, _, c net.Conn) {
		defer c.Close()
		buf := make([]byte, len("behind the request"))
		n, _ := io.ReadFull(c, buf)
		got <- string(buf[:n])
	})
	c, err := net.Dial("unix", filepath.Join(n.dir("b"), Instance, "in.sock"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	if _, err := io.WriteString(c, "POST /v1/stream HTTP/1.1\r\nHost: w\r\n\r\nbehind the request"); err != nil {
		t.Fatal(err)
	}
	// Nothing more comes: a handler that was not given the bytes reads the
	// end at once and fails here, instead of waiting for them.
	if err := c.(*net.UnixConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if s, ok := testwait.Recv(t, got, "the handler to read the bytes behind the request"); !ok || s != "behind the request" {
		t.Fatalf("handler read %q", s)
	}
}
