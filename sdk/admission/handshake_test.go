package admission

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/testwait"
)

// hub listens on a socket in a fresh directory and hands each accepted
// connection to serve in its own goroutine. Whatever is still open at the
// end of the test is closed, so a failing test leaves nothing behind.
func hub(t *testing.T, serve func(c net.Conn)) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "admh")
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
	accepted := make(chan net.Conn, 1)
	t.Cleanup(func() {
		select {
		case c := <-accepted:
			c.Close()
		default:
		}
	})
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		accepted <- c
		serve(c)
	}()
	return sock
}

func readHead(c net.Conn) {
	buf := make([]byte, 4096)
	_, _ = c.Read(buf)
}

// Bytes Warren sends in the same write as the 101 (its first h2c frames)
// must reach the session, whichever way the kernel coalesced the writes.
func TestHandshakeKeepsBytesBehind101(t *testing.T) {
	sock := hub(t, func(c net.Conn) {
		readHead(c)
		_, _ = c.Write([]byte("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: h2c-warren\r\n\r\nPREFACE"))
	})
	c, _, err := handshake(context.Background(), sock, []byte("{}"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	got := make(chan string, 1)
	go func() {
		b := make([]byte, 7)
		_, err := io.ReadFull(c, b)
		if err != nil {
			got <- err.Error()
			return
		}
		got <- string(b)
	}()
	if s, _ := testwait.Recv(t, got, "the bytes behind the 101"); s != "PREFACE" {
		t.Fatalf("read %q", s)
	}
}

// A refused handshake closes the connection: the far side sees EOF, not a
// connection that stays open until a collection.
func TestHandshakeRefusalCloses(t *testing.T) {
	eof := make(chan error, 1)
	sock := hub(t, func(c net.Conn) {
		readHead(c)
		_, _ = c.Write([]byte("HTTP/1.1 403 Forbidden\r\nContent-Length: 2\r\n\r\nno"))
		// The plugin's body may still be on its way; the close ends the reads.
		var err error
		for err == nil {
			_, err = c.Read(make([]byte, 64))
		}
		eof <- err
	})
	if _, _, err := handshake(context.Background(), sock, []byte("{}")); err == nil {
		t.Fatal("no error")
	}
	if err, _ := testwait.Recv(t, eof, "the far side to see the close"); err != io.EOF {
		t.Fatalf("far side read %v, want EOF", err)
	}
}
