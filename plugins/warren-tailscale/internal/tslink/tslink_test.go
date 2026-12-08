package tslink_test

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/plugins/warren-tailscale/internal/tailscale/fakets"
	"github.com/warren-mesh/warren-mesh/plugins/warren-tailscale/internal/tslink"
	"github.com/warren-mesh/warren-mesh/plugins/warren-tailscale/internal/tslink/warrenfake"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

var to = testwait.Timeout()

func tmp(t *testing.T) string {
	d, err := os.MkdirTemp("", "wt")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(d) })
	return d
}

func freePort(t *testing.T) int {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

type env struct {
	t    *testing.T
	root string
	ts   *fakets.Net
	port int
}

func newEnv(t *testing.T) *env {
	root := tmp(t)
	ts := fakets.New(root)
	t.Cleanup(ts.Close)
	return &env{t: t, root: root, ts: ts, port: freePort(t)}
}

// plugin starts a plugin for a new device named name (component dir
// root/name, so the component id is name).
func (e *env) plugin(name string, tags []string) (fakets.Device, string) {
	dev, sock, err := e.ts.JoinTagged(name, tags)
	if err != nil {
		e.t.Fatal(err)
	}
	dir := filepath.Join(e.root, name)
	if err := os.Mkdir(dir, 0o700); err != nil {
		e.t.Fatal(err)
	}
	e.start(sock, dir)
	return dev, dir
}

func (e *env) start(sock, dir string) {
	ctx, cancel := context.WithCancel(context.Background())
	p := tslink.New(tslink.Config{Tag: fakets.Tag, Port: e.port, Socket: sock, Dir: dir, Version: "test",
		PollInterval: 100 * time.Millisecond, BackoffMin: 20 * time.Millisecond, BackoffMax: 100 * time.Millisecond, DialTimeout: 2 * time.Second})
	done := make(chan struct{})
	go func() { _ = p.Run(ctx); close(done) }()
	e.t.Cleanup(func() { cancel(); <-done })
}

func (e *env) fake(dir string) *warrenfake.Fake {
	f, err := warrenfake.New(dir)
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(f.Close)
	if err := f.WaitLink(to); err != nil {
		e.t.Fatal(err)
	}
	return f
}

func (e *env) addr(d fakets.Device) string { return net.JoinHostPort(d.IP, strconv.Itoa(e.port)) }

func TestRoutesTagFilter(t *testing.T) {
	e := newEnv(t)
	a, dir := e.plugin("a", []string{fakets.Tag})
	b, _, _ := e.ts.Join("b")
	c, _, _ := e.ts.JoinTagged("c", nil)
	d, _, _ := e.ts.Join("d")
	e.ts.Set("d", func(d *fakets.Device) { d.Online = false })
	_ = c
	_ = d
	f := e.fake(dir)
	rs, err := f.WaitRoutes(to, func(rs []warrenfake.Route) bool { return len(rs) == 1 })
	if err != nil {
		t.Fatal(err)
	}
	if rs[0].Name != "b" || rs[0].Address != e.addr(b) {
		t.Fatalf("routes %v", rs)
	}
	if got := f.Self(); got.Name != "a" || got.Address != e.addr(a) {
		t.Fatalf("self %v", got)
	}
	// The untagged device gets the tag: the list follows within a poll.
	e.ts.Set("c", func(d *fakets.Device) { d.Tags = []string{fakets.Tag} })
	if _, err := f.WaitRoutes(to, func(rs []warrenfake.Route) bool { return len(rs) == 2 }); err != nil {
		t.Fatal(err)
	}
}

func TestDialAndChannelEndToEnd(t *testing.T) {
	e := newEnv(t)
	_, dirA := e.plugin("a", []string{fakets.Tag})
	b, dirB := e.plugin("b", []string{fakets.Tag})
	fa, fb := e.fake(dirA), e.fake(dirB)
	if err := fb.WaitLink(to); err != nil {
		t.Fatal(err)
	}
	if _, err := fa.WaitRoutes(to, func(rs []warrenfake.Route) bool { return len(rs) == 1 }); err != nil {
		t.Fatal(err)
	}
	// A route says b is on the tailnet, not that b's listener accepts yet:
	// Warren retries a refused dial, and so does the test.
	var ac net.Conn
	testwait.For(t, "b's listener to accept a dial through a's Warren", func() bool {
		var err error
		ac, err = fa.Dial(e.addr(b))
		return err == nil
	})
	in, ok := testwait.Recv(t, fb.Incoming(), "the incoming channel on b")
	if !ok {
		t.Fatal("incoming channel closed")
	}
	if host, _, _ := net.SplitHostPort(in.Address); host != "127.0.0.1" && host != "127.0.0.10" {
		t.Logf("remote address %s", in.Address)
	}
	bc := in.Conn
	defer ac.Close()
	defer bc.Close()

	read := func(c net.Conn, n int) string {
		_ = c.SetReadDeadline(time.Now().Add(to)) // testwait:ok safety-net read deadline, scaled
		buf := make([]byte, n)
		if _, err := io.ReadFull(c, buf); err != nil {
			t.Fatal(err)
		}
		return string(buf)
	}
	if _, err := ac.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	if got := read(bc, 5); got != "hello" {
		t.Fatalf("got %q", got)
	}
	// Half close a to b: b sees EOF, can still answer.
	ac.(interface{ CloseWrite() error }).CloseWrite()
	_ = bc.SetReadDeadline(time.Now().Add(to)) // testwait:ok safety-net read deadline, scaled
	if n, err := bc.Read(make([]byte, 1)); n != 0 || err != io.EOF {
		t.Fatalf("want EOF, got %d %v", n, err)
	}
	if _, err := bc.Write([]byte("bye")); err != nil {
		t.Fatal(err)
	}
	if got := read(ac, 3); got != "bye" {
		t.Fatalf("got %q", got)
	}
	bc.(interface{ CloseWrite() error }).CloseWrite()
	_ = ac.SetReadDeadline(time.Now().Add(to)) // testwait:ok safety-net read deadline, scaled
	if n, err := ac.Read(make([]byte, 1)); n != 0 || err != io.EOF {
		t.Fatalf("want EOF, got %d %v", n, err)
	}
}

func TestFailedDial(t *testing.T) {
	e := newEnv(t)
	_, dir := e.plugin("a", []string{fakets.Tag})
	f := e.fake(dir)
	_, err := f.Dial("127.0.0.1:" + strconv.Itoa(freePort(t)))
	var de *warrenfake.DialError
	if !errors.As(err, &de) || de.Status != 502 || de.Code != "not-sent" {
		t.Fatalf("want 502 not-sent, got %v", err)
	}
}

func TestIncomingFromUntaggedDropped(t *testing.T) {
	e := newEnv(t)
	b, dir := e.plugin("b", []string{fakets.Tag})
	cdev, _, _ := e.ts.JoinTagged("c", nil)
	f := e.fake(dir)
	// Wait until b listens.
	var c net.Conn
	d := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.ParseIP(cdev.IP)}, Timeout: time.Second}
	testwait.For(t, "b's listener to accept a dial from the untagged peer", func() bool {
		var err error
		c, err = d.Dial("tcp", e.addr(b))
		return err == nil
	})
	defer c.Close()
	_ = c.SetReadDeadline(time.Now().Add(to)) // testwait:ok safety-net read deadline, scaled
	if _, err := c.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("want the connection closed, got %v", err)
	}
	select {
	case in := <-f.Incoming():
		t.Fatalf("untagged peer reached Warren: %v", in.Address)
	case <-time.After(200 * time.Millisecond): // testwait:ok negative check, untagged peer must not reach Warren
	}
}

func TestAdmission(t *testing.T) {
	e := newEnv(t)
	_, dir := e.plugin("a", []string{fakets.Tag})
	b, _, _ := e.ts.Join("b")
	cdev, _, _ := e.ts.JoinTagged("c", nil)
	f := e.fake(dir)
	if err := f.WaitAdmission(to); err != nil {
		t.Fatal(err)
	}
	route := func(comp, ip string) *warrenfake.CheckRoute {
		return &warrenfake.CheckRoute{Component: comp, Name: "x", Address: ip + ":5555"}
	}
	cases := []struct {
		name  string
		check warrenfake.Check
		want  warrenfake.Verdict
	}{
		{"accept", warrenfake.Check{Claim: "b", Route: route("a", b.IP)}, warrenfake.Verdict{Verdict: "accept", Node: "b"}},
		{"name mismatch", warrenfake.Check{Claim: "z", Route: route("a", b.IP)}, warrenfake.Verdict{Verdict: "reject", Error: "untrusted"}},
		{"untagged", warrenfake.Check{Claim: "c", Route: route("a", cdev.IP)}, warrenfake.Verdict{Verdict: "reject", Error: "untrusted"}},
		{"whois failure", warrenfake.Check{Claim: "b", Route: route("a", "127.0.0.99")}, warrenfake.Verdict{Verdict: "reject", Error: "untrusted"}},
		{"other component", warrenfake.Check{Claim: "b", Route: route("other", b.IP)}, warrenfake.Verdict{Verdict: "pass"}},
		{"no route", warrenfake.Check{Claim: "b"}, warrenfake.Verdict{Verdict: "pass"}},
	}
	for i, tc := range cases {
		tc.check.ID, tc.check.Direction, tc.check.Code = "c"+strconv.Itoa(i), "in", "none"
		v, err := f.Check(tc.check, to)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if v.Verdict != tc.want.Verdict || v.Node != tc.want.Node || v.Error != tc.want.Error {
			t.Errorf("%s: got %+v want %+v", tc.name, v, tc.want)
		}
	}
}

func TestReconnectAfterWarrenRestart(t *testing.T) {
	e := newEnv(t)
	// The plugin starts while Warren is not there at all.
	_, dir := e.plugin("a", []string{fakets.Tag})
	e.ts.Join("b")
	time.Sleep(100 * time.Millisecond) // testwait:ok lets the plugin run with no Warren present; not observable from the test
	f1 := e.fake(dir)
	if _, err := f1.WaitRoutes(to, func(rs []warrenfake.Route) bool { return len(rs) == 1 }); err != nil {
		t.Fatal(err)
	}
	if err := f1.WaitAdmission(to); err != nil {
		t.Fatal(err)
	}
	f1.Close()
	f2 := e.fake(dir)
	if _, err := f2.WaitRoutes(to, func(rs []warrenfake.Route) bool { return len(rs) == 1 }); err != nil {
		t.Fatal(err)
	}
	if err := f2.WaitAdmission(to); err != nil {
		t.Fatal(err)
	}
}
