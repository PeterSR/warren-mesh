package main

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/daemon"
)

// The refusal check of uninstall, on its own: what it asks the node, and what
// it does when the node cannot answer.
func TestAdmitUninstall(t *testing.T) {
	ctx := context.Background()
	member := daemon.Status{Mesh: "m", State: "active", Members: 3}
	alone := daemon.Status{Mesh: "m", State: "active", Members: 1}
	withKey := func(t *testing.T) string {
		state := t.TempDir()
		if err := os.WriteFile(filepath.Join(state, "node.key"), []byte("k"), 0o600); err != nil {
			t.Fatal(err)
		}
		return state
	}
	unreachable := func(t *testing.T) *client {
		dir, err := os.MkdirTemp("/tmp", "ua-")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.RemoveAll(dir) })
		if err := os.Mkdir(filepath.Join(dir, "m"), 0o700); err != nil {
			t.Fatal(err)
		}
		return &client{sock: filepath.Join(dir, "m", "control.sock")}
	}
	answering := func(t *testing.T, s daemon.Status) *client {
		return startFakeDaemon(t, &fakeDaemon{status: s})
	}
	cases := []struct {
		name    string
		ctl     func(*testing.T) *client
		force   bool
		resumed bool
		want    string // "" admits
	}{
		{"a member with others is refused", func(t *testing.T) *client { return answering(t, member) }, false, false, "would keep a dead member"},
		{"--force admits it", func(t *testing.T) *client { return answering(t, member) }, true, false, ""},
		{"alone admits", func(t *testing.T) *client { return answering(t, alone) }, false, false, ""},
		{"left admits", func(t *testing.T) *client { return answering(t, daemon.Status{Mesh: "m", State: "left", Members: 3}) }, false, false, ""},
		{"leaving is refused", func(t *testing.T) *client {
			return answering(t, daemon.Status{Mesh: "m", State: "leaving", Members: 3})
		}, false, false, "leaving"},
		{"leaving is refused on a retry that is answered", func(t *testing.T) *client {
			return answering(t, daemon.Status{Mesh: "m", State: "leaving", Members: 3})
		}, false, true, "leaving"},
		{"a retry that finds the node running again asks again", func(t *testing.T) *client { return answering(t, member) }, false, true, "would keep a dead member"},
		{"unreachable with a key is refused", unreachable, false, false, "cannot tell"},
		{"unreachable with a key is forced", unreachable, true, false, ""},
		{"unreachable on a retry was stopped by the failed attempt", unreachable, false, true, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := admitUninstall(c.ctl(t), withKey(t), c.force)(ctx, c.resumed)
			if c.want == "" && err != nil || c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)) {
				t.Fatalf("admit = %v, want %q", err, c.want)
			}
		})
	}
	t.Run("unreachable without a key admits", func(t *testing.T) {
		if err := admitUninstall(unreachable(t), t.TempDir(), false)(ctx, false); err != nil {
			t.Fatal(err)
		}
	})
}

// A node that accepts the connection and never answers does not hang the
// uninstall: the status call has a deadline, and counts as unreachable.
func TestAdmitUninstallStatusHasADeadline(t *testing.T) {
	old := statusTimeout
	statusTimeout = 100 * time.Millisecond
	t.Cleanup(func() { statusTimeout = old })
	base, err := os.MkdirTemp("/tmp", "ud-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(base) })
	if err := os.Mkdir(filepath.Join(base, "m"), 0o700); err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(base, "m", "control.sock")
	ln, err := net.Listen("unix", sock)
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
			t.Cleanup(func() { c.Close() })
		}
	}()
	state := t.TempDir()
	if err := os.WriteFile(filepath.Join(state, "node.key"), []byte("k"), 0o600); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- admitUninstall(&client{sock: sock}, state, false)(context.Background(), false) }()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "cannot tell") {
			t.Fatalf("admit = %v", err)
		}
	case <-time.After(10 * time.Second): // testwait:ok bound on a test that must not hang
		t.Fatal("the status call has no deadline")
	}
}
