package admission

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/h2c"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/conntest"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// hub listens on a socket in a fresh directory (under TMPDIR, kept short for
// the socket path limit) and hands the first accepted connection to serve in
// its own goroutine. serve gets no t: it reports through channels.
func hub(t *testing.T, serve func(c net.Conn)) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "admh")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, Socket)
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		serve(c)
	}()
	return sock
}

// readRequest reads the plugin's handshake request, head and body.
func readRequest(c net.Conn) error {
	req, err := http.ReadRequest(bufio.NewReader(c))
	if err != nil {
		return err
	}
	_, err = io.Copy(io.Discard, req.Body)
	return err
}

const switching = "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: h2c-warren\r\n\r\n"

// Bytes Warren sends in the same write as the 101 (its first h2c frames)
// must reach the session, whichever way the kernel coalesced the writes. The
// far side closes right after its write, so a prefix the handshake lost shows
// at once as a short read.
func TestHandshakeKeepsBytesBehind101(t *testing.T) {
	sock := hub(t, func(c net.Conn) {
		defer c.Close()
		if readRequest(c) != nil {
			return
		}
		_, _ = c.Write([]byte(switching + "PREFACE"))
	})
	c, _, err := handshake(context.Background(), sock, []byte("{}"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	b := make([]byte, 7)
	if _, err := io.ReadFull(c, b); err != nil || string(b) != "PREFACE" {
		t.Fatalf("read %q, %v", b, err)
	}
}

// A refused handshake closes the connection: by the time it returns, the far
// side has the refusal and then the end of the stream, not an open
// connection that waits for a collection to close it.
func TestHandshakeRefusalCloses(t *testing.T) {
	far := make(chan net.Conn, 1)
	sock := hub(t, func(c net.Conn) {
		if readRequest(c) != nil {
			c.Close()
			return
		}
		_, _ = c.Write([]byte("HTTP/1.1 403 Forbidden\r\nContent-Length: 2\r\n\r\nno"))
		far <- c
	})
	if _, _, err := handshake(context.Background(), sock, []byte("{}")); err == nil {
		t.Fatal("no error")
	}
	c, _ := testwait.Recv(t, far, "the accepted connection")
	defer c.Close()
	_, err := conntest.DrainNow(c)
	if errors.Is(err, errors.ErrUnsupported) {
		t.Skip("no non-blocking read here")
	}
	if err != io.EOF {
		t.Fatalf("far side after the refusal: %v, want EOF (the connection is still open)", err)
	}
}

// A 101 that does not switch to h2c-warren is no session.
func TestHandshakeWantsTheUpgradeHeader(t *testing.T) {
	sock := hub(t, func(c net.Conn) {
		defer c.Close()
		if readRequest(c) != nil {
			return
		}
		_, _ = c.Write([]byte("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\n\r\n"))
	})
	if _, _, err := handshake(context.Background(), sock, []byte("{}")); err == nil {
		t.Fatal("a 101 without Upgrade: h2c-warren was taken")
	}
}

// Cancelling Serve's context ends it even when Warren holds the long poll
// open and never closes its end: the context is on every request.
func TestServeStopsOnCancelWhileThePollIsHeld(t *testing.T) {
	release := make(chan struct{})
	polled := make(chan struct{}, 1)
	hubCtx, stopHub := context.WithCancel(context.Background())
	sock := hub(t, func(c net.Conn) {
		defer c.Close()
		if readRequest(c) != nil {
			return
		}
		if _, err := c.Write([]byte(switching)); err != nil {
			return
		}
		_ = h2c.ServeConn(hubCtx, own.Wrap(c), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case polled <- struct{}{}:
			default:
			}
			<-release // held: neither a cancel from the plugin nor a close ends it
		}))
	})
	t.Cleanup(func() { close(release); stopHub() })
	p := &Plugin{Dir: filepath.Dir(sock), Judge: func(context.Context, Session, Check) Verdict { return Pass() }}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	res := make(chan error, 1)
	go func() { _, err := p.Serve(ctx); res <- err }()
	testwait.Recv(t, polled, "the long poll to reach Warren")
	cancel()
	err, _ := testwait.Recv(t, res, "Serve to return")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Serve returned %v, want context.Canceled", err)
	}
}
