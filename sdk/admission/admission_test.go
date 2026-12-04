package admission_test

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	core "github.com/warren-mesh/warren-mesh/internal/admission"
	"github.com/warren-mesh/warren-mesh/internal/testwait"
	"github.com/warren-mesh/warren-mesh/sdk/admission"
)

// A plugin built on the SDK gets its config at the handshake, sees the
// checks of Warren's admission hub and its verdicts reach the hub.
func TestPluginAgainstWarren(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "adm")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	ln, err := net.Listen("unix", filepath.Join(dir, admission.Socket))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hub := core.NewHub()
	hub.SetNode("alpha", "ed25519:alpha")
	go hub.ServeConfigured(ctx, "ts", ln, 5*time.Second, json.RawMessage(`{"tag":"tag:warren"}`))

	sessions := make(chan admission.Session, 1)
	p := &admission.Plugin{Dir: dir, Version: "test",
		OnSession: func(s admission.Session) { sessions <- s },
		Judge: func(_ context.Context, s admission.Session, c admission.Check) admission.Verdict {
			if c.Route == nil || c.Route.Component != "ts" {
				return admission.Pass()
			}
			if c.Claim == "beta" {
				return admission.Accept("beta", string(s.Config))
			}
			return admission.Reject("untrusted", "not beta")
		}}
	go p.Run(ctx)
	s, _ := testwait.Recv(t, sessions, "a session")
	if s.Node != "alpha" || string(s.Config) != `{"tag":"tag:warren"}` {
		t.Fatalf("session %+v", s)
	}
	for claim, want := range map[string]string{"beta": "accept", "gamma": "reject"} {
		var vs []core.Verdict
		// The hub knows the plugin once its session is registered.
		testwait.For(t, "the plugin's session to register with the hub", func() bool {
			vs = hub.Ask(ctx, core.Check{Component: "ts", Direction: admission.In, Claim: claim, Key: "ed25519:x", RouteName: claim, Address: "100.64.0.2:1"})
			return len(vs) > 0
		})
		if len(vs) != 1 || vs[0].Verdict != want {
			t.Fatalf("%s: verdicts %+v, want %s", claim, vs, want)
		}
	}
}

// A handshake whose config does not decode is not a session that came up:
// Serve reports false, so Run keeps backing off instead of retrying at
// once.
func TestMalformedConfigNoSession(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "adm")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	ln, err := net.Listen("unix", filepath.Join(dir, admission.Socket))
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				buf := make([]byte, 4096)
				_, _ = c.Read(buf)
				_, _ = c.Write([]byte("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: h2c-warren\r\nX-Warren-Admission-Config: !!not-base64!!\r\n\r\n"))
				time.Sleep(time.Second) // testwait:ok keep the connection open while the client rejects the handshake
			}()
		}
	}()
	p := &admission.Plugin{Dir: dir, Judge: func(context.Context, admission.Session, admission.Check) admission.Verdict { return admission.Pass() }}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	up, err := p.Serve(ctx)
	if up || err == nil {
		t.Fatalf("Serve = %v, %v; want false and an error", up, err)
	}
}
