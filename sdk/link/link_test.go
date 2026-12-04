package link

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/testwait"
	"github.com/warren-mesh/warren-mesh/internal/upgrade"
)

func TestSetRoutesKeepsSelfFromUpdate(t *testing.T) {
	c := &Client{Self: Self{Name: "a", Address: "x"}}
	c.Update(Self{Name: "b", Address: "y"}, nil)
	c.SetRoutes([]Route{{Address: "r"}})
	self, rs, ok := c.state()
	if !ok || self.Name != "b" || self.Address != "y" || len(rs) != 1 {
		t.Errorf("self %v routes %v ok %v: SetRoutes reverted the self set by Update", self, rs, ok)
	}
	d := &Client{Self: Self{Name: "a", Address: "x"}}
	d.SetRoutes([]Route{{Address: "r"}})
	if self, _, _ := d.state(); self.Name != "a" {
		t.Errorf("without an Update the initial self stays: %v", self)
	}
}

type networkFunc func(context.Context, string) (net.Conn, error)

func (f networkFunc) Dial(ctx context.Context, address string) (net.Conn, error) {
	return f(ctx, address)
}

func TestConnectKeepsOpaqueSSHAddress(t *testing.T) {
	address := "user@[2001:db8::1]"
	dialed := make(chan string, 1)
	c := &Client{Net: networkFunc(func(_ context.Context, address string) (net.Conn, error) {
		dialed <- address
		return nil, errors.New("test dial failure")
	})}
	local, plugin := net.Pipe()
	defer local.Close()
	go c.connect(context.Background(), plugin)
	if _, err := fmt.Fprintf(local, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", address, address); err != nil {
		t.Fatal(err)
	}
	res, err := http.ReadResponse(bufio.NewReader(local), &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 502 {
		t.Fatalf("unexpected status %d", res.StatusCode)
	}
	select {
	case got := <-dialed:
		if got != address {
			t.Fatalf("dialed %q, want %q", got, address)
		}
	default:
		t.Fatal("address did not reach the link")
	}
}

// Warren counts a routes request as held before its 200 reaches the client.
// A peer's connection arriving in that gap must still be offered to Warren,
// which decides whether the link is up; the client has not seen the 200 yet.
func TestIncomingLeavesUpCheckToWarren(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "lk")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	sock := filepath.Join(dir, "link.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan net.Conn, 1)
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/link/channels" {
			http.NotFound(w, r)
			return
		}
		c, err := upgrade.Accept(w, r, "warren-channel", nil)
		if err == nil {
			got <- c
		}
	})}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()

	c := &Client{Socket: sock}
	if c.Up() {
		t.Fatal("client up without a routes request")
	}
	peer, nc := net.Pipe()
	defer peer.Close()
	go c.Incoming(context.Background(), nc, "peer:1", nil)
	wc, _ := testwait.Recv(t, got, "the connection reaching Warren")
	defer wc.Close()
	go func() { _, _ = peer.Write([]byte("hi")) }()
	_ = wc.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on the read, the bytes are already written
	buf := make([]byte, 2)
	if _, err := io.ReadFull(wc, buf); err != nil || string(buf) != "hi" {
		t.Fatalf("read %q, %v", buf, err)
	}
}
