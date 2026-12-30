//go:build !windows

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/mesh"
)

// dialRig is a private runtime directory with the sockets Warren would serve.
type dialRig struct {
	dir string
	ctl *client
}

func newDialRig(t *testing.T) *dialRig {
	t.Helper()
	root, err := os.MkdirTemp("", "dial") // short, for the socket paths
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	dir := filepath.Join(root, "m")
	if err := os.MkdirAll(filepath.Join(dir, "admin", "to"), 0o700); err != nil {
		t.Fatal(err)
	}
	return &dialRig{dir: dir, ctl: &client{sock: filepath.Join(dir, "control.sock")}}
}

func (r *dialRig) listen(t *testing.T, path ...string) net.Listener {
	t.Helper()
	ln, err := net.Listen("unix", filepath.Join(append([]string{r.dir}, path...)...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	return ln
}

// control serves the member list.
func (r *dialRig) control(t *testing.T, members ...mesh.Member) {
	t.Helper()
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(membersResponse{Members: members})
	})}
	go srv.Serve(r.listen(t, "control.sock")) // testwait:ok closed by the cleanup below
	t.Cleanup(func() { _ = srv.Close() })
}

// service answers on the operator's socket of one target.
func (r *dialRig) service(t *testing.T, target string, serve func(*net.UnixConn)) {
	t.Helper()
	ln := r.listen(t, "admin", "to", target+".sock")
	go func() { // testwait:ok ends when the listener is closed by its cleanup
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			serve(c.(*net.UnixConn))
			_ = c.Close()
		}
	}()
}

// answerAtEOF reads to the end before it answers, so it needs the half close.
func answerAtEOF(c *net.UnixConn) {
	b, _ := io.ReadAll(c)
	_, _ = c.Write(append([]byte("got:"), b...))
}

func (r *dialRig) dial(address string, in io.Reader) (string, error) {
	conn, err := dialService(context.Background(), r.ctl, address)
	if err != nil {
		return "", err
	}
	var out bytes.Buffer
	err = pipeStream(conn, in, &out)
	return out.String(), err
}

func TestDialReachesTheOperatorSocket(t *testing.T) {
	const (
		key  = "ed25519:zjDWVm0-zGKwbioRMbSobj04vN8DUMsq1vyj6LiQZyM"
		gone = "ed25519:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
	)
	r := newDialRig(t)
	r.control(t, mesh.Member{Key: gone, Name: "laptop"}, mesh.Member{Key: key, Name: "laptop", Active: true})
	r.service(t, "echo@laptop", answerAtEOF)
	r.service(t, "echo@box.laptop", answerAtEOF)
	const raw = "a\x1b[31m\x00\xff\r\n"
	for _, address := range []string{"echo@laptop", "warren:echo@laptop", "warren://echo@laptop", "echo@box.laptop", "warren:echo@" + key} {
		if got, err := r.dial(address, strings.NewReader(raw)); err != nil || got != "got:"+raw {
			t.Errorf("%s: %q %v", address, got, err)
		}
	}
	for address, why := range map[string]string{
		"other@laptop": "does not see a service other@laptop",
		"echo@" + gone: "no active member has the key",
	} {
		if _, err := r.dial(address, strings.NewReader("")); err == nil || !strings.Contains(err.Error(), why) {
			t.Errorf("%s: %v, want %q", address, err, why)
		}
	}
}

func TestDialWarrenNotRunning(t *testing.T) {
	r := newDialRig(t)
	if _, err := r.dial("echo@laptop", strings.NewReader("")); err == nil || !strings.Contains(err.Error(), "is warren running?") {
		t.Fatalf("got %v", err)
	}
}

// Warren closes the connection when it cannot open the stream. Where that can
// be told from a service that said nothing, it is an error.
func TestDialRefusedStream(t *testing.T) {
	r := newDialRig(t)
	r.control(t)
	if runtime.GOOS == "linux" { // other systems do not reset a unix socket closed with input unread
		r.service(t, "shut@laptop", func(c *net.UnixConn) {
			var one [1]byte
			_, _ = c.Read(one[:])
		})
		if _, err := r.dial("shut@laptop", strings.NewReader("hello\n")); err != errNoAnswer {
			t.Errorf("input sent: got %v", err)
		}
	}
	r.service(t, "closed@laptop", func(*net.UnixConn) {})
	open, w := io.Pipe()
	defer w.Close()
	if _, err := r.dial("closed@laptop", open); err != errNoAnswer {
		t.Errorf("input open: got %v", err)
	}
}

// A service that takes input and says nothing is not an error.
func TestDialSilentService(t *testing.T) {
	r := newDialRig(t)
	r.control(t)
	r.service(t, "sink@laptop", func(c *net.UnixConn) { _, _ = io.Copy(io.Discard, c) })
	if got, err := r.dial("sink@laptop", strings.NewReader("hello\n")); err != nil || got != "" {
		t.Fatalf("got %q %v", got, err)
	}
}
