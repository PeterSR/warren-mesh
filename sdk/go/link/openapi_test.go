package link

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/openapitest"
)

type failNet struct{ err error }

func (f failNet) Dial(context.Context, string) (net.Conn, error) { return nil, f.err }

// dial.sock is served by the plugin, in raw HTTP, not by a mux: this holds
// the plugin side against dial.yaml by what it answers.
func TestDialSocketMatchesOpenAPI(t *testing.T) {
	doc := openapitest.Load(t, "dial.yaml")
	var documented map[string]any
	for _, op := range doc.Ops() {
		if op.Method == "CONNECT" {
			documented = op.Item["responses"].(map[string]any)
		}
	}
	if documented == nil {
		t.Fatal("dial.yaml lacks x-connect")
	}

	dir, _ := os.MkdirTemp("", "dl")
	defer os.RemoveAll(dir)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	target, _ := net.Listen("tcp", "127.0.0.1:0")
	defer target.Close()
	go func() {
		for {
			c, err := target.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	}()
	failing := &Client{Net: failNet{errors.New("refused")}, DialTimeout: time.Second}

	do := func(c *Client, method, host string) (int, string) {
		t.Helper()
		ln2, _ := net.Listen("unix", filepath.Join(dir, fmt.Sprint(time.Now().UnixNano())))
		defer ln2.Close()
		go c.serveDial(ctx, ln2)
		conn, err := net.Dial("unix", ln2.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		fmt.Fprintf(conn, "%s %s HTTP/1.1\r\nHost: %s\r\n\r\n", method, host, host)
		resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: method})
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, resp.Header.Get("X-Warren-Error")
	}
	for name, tc := range map[string]struct {
		c      *Client
		method string
		status int
		code   string
	}{
		"reached":       {&Client{Net: tcpNet{}}, "CONNECT", 200, ""},
		"not reached":   {failing, "CONNECT", 502, "not-sent"},
		"not a CONNECT": {failing, "GET", 400, "bad-request"},
	} {
		status, code := do(tc.c, tc.method, target.Addr().String())
		if status != tc.status || code != tc.code {
			t.Errorf("%s: %d %q, want %d %q", name, status, code, tc.status, tc.code)
		}
		if _, ok := documented[strconv.Itoa(status)]; !ok {
			t.Errorf("%s: dial.yaml does not document the status %d", name, status)
		}
	}
}

type tcpNet struct{}

func (tcpNet) Dial(ctx context.Context, a string) (net.Conn, error) {
	var d net.Dialer
	return d.DialContext(ctx, "tcp", a)
}
