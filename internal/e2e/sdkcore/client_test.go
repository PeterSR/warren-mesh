package sdkcore_test

import (
	"bufio"
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/mesh"
	"github.com/warren-mesh/warren-mesh/internal/svc"
	"github.com/warren-mesh/warren-mesh/sdk/go/client"
	"github.com/warren-mesh/warren-mesh/sdk/go/link"
	"github.com/warren-mesh/warren-mesh/sdk/go/link/tcplink"
	"github.com/warren-mesh/warren-mesh/sdk/go/selector"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

type node struct {
	*mesh.Node
	link *tcplink.Link
	reg  *svc.Registry
	rt   string
}

func start(t *testing.T, ctx context.Context, name string) *node {
	root, _ := os.MkdirTemp("", "wc")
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
