package nodekey

import (
	"crypto/tls"
	"net"
	"path/filepath"
	"testing"
	"time"
)

// resumes runs three channels from one client with a session cache against
// one server Config, and reports whether any of them resumed a session.
func resumes(t *testing.T, scfg *tls.Config, client *Key) bool {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	cache := tls.NewLRUClientSessionCache(4)
	resumed := false
	for range 3 {
		done := make(chan struct{})
		go func() {
			defer close(done)
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer c.Close()
			sc := tls.Server(c, scfg)
			if sc.Handshake() != nil {
				return
			}
			_, _ = sc.Write([]byte{1})
			_ = sc.SetReadDeadline(time.Now().Add(time.Second)) // testwait:ok a bounded read of the tickets, not a wait for a condition
			_, _ = sc.Read(make([]byte, 1))
		}()
		raw, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		cfg := client.TLSConfig(false)
		cfg.ClientSessionCache = cache
		cfg.ServerName = "warren" // a fixed cache key
		// The client is as willing as can be: only the server's setting
		// is under test.
		cfg.SessionTicketsDisabled = false
		tc := tls.Client(raw, cfg)
		if err := tc.Handshake(); err != nil {
			t.Fatal(err)
		}
		resumed = resumed || tc.ConnectionState().DidResume
		// Read the tickets (if any) and the byte, so the cache fills.
		_ = tc.SetReadDeadline(time.Now().Add(time.Second)) // testwait:ok a bounded read of the tickets, not a wait for a condition
		_, _ = tc.Read(make([]byte, 1))
		tc.Close()
		<-done
	}
	return resumed
}

// PeerKey and the member check rely on a full handshake on every channel,
// so one Config used for many channels, which a later change might do, must
// not resume a session.
func TestReusedTLSConfigDoesNotResume(t *testing.T) {
	server, err := Load(filepath.Join(t.TempDir(), "s"))
	if err != nil {
		t.Fatal(err)
	}
	client, err := Load(filepath.Join(t.TempDir(), "c"))
	if err != nil {
		t.Fatal(err)
	}
	for _, isServer := range []bool{false, true} {
		if !server.TLSConfig(isServer).SessionTicketsDisabled {
			t.Fatalf("TLSConfig(%v) allows session tickets", isServer)
		}
	}
	if resumes(t, server.TLSConfig(true), client) {
		t.Fatal("a channel resumed a TLS session on a reused config")
	}
	// The control: without the setting the same exchange does resume, so
	// the test would see a resumption.
	cfg := server.TLSConfig(true)
	cfg.SessionTicketsDisabled = false
	if !resumes(t, cfg, client) {
		t.Fatal("the control did not resume: the test cannot see resumption")
	}
}
