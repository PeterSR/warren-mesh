package upgrade

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/conntest"
	"github.com/warren-mesh/warren-mesh/internal/httpx"
	"github.com/warren-mesh/warren-mesh/internal/own"
	"github.com/warren-mesh/warren-mesh/internal/testwait"
)

type brokenRead struct{ net.Conn }

func (brokenRead) Read([]byte) (int, error) { return 0, errors.New("connection reset") }

func tcpPair(t *testing.T) (net.Conn, net.Conn) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	ch := make(chan net.Conn, 1)
	go func() { c, _ := ln.Accept(); ch <- c }()
	c1, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	c2 := <-ch
	t.Cleanup(func() { c1.Close(); c2.Close() })
	return c1, c2
}

func TestPipeReadErrorClosesBothEnds(t *testing.T) {
	a1, a2 := tcpPair(t)
	b1, b2 := tcpPair(t)
	done := make(chan struct{})
	go func() { Pipe(brokenRead{a1}, b1); close(done) }()
	testwait.Closed(t, done, "Pipe to end after a read error")
	_ = b2.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok safety-net deadline, scaled
	// A failed copy aborts: the far ends read a reset, or the end.
	if _, err := io.ReadAll(b2); err != nil && !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("far end of b not closed: %v", err)
	}
	_ = a2.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok safety-net deadline, scaled
	if _, err := io.ReadAll(a2); err != nil && !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("far end of a not closed: %v", err)
	}
}

func TestPipeCleanHalfCloseKeepsOtherDirection(t *testing.T) {
	a1, a2 := tcpPair(t)
	b1, b2 := tcpPair(t)
	go Pipe(a1, b1)
	_, _ = a2.Write([]byte("req"))
	_ = CloseWrite(a2)
	got, _ := io.ReadAll(b2)
	if string(got) != "req" {
		t.Fatalf("got %q", got)
	}
	_, _ = b2.Write([]byte("resp"))
	b2.Close()
	got, _ = io.ReadAll(a2)
	if string(got) != "resp" {
		t.Fatalf("got %q", got)
	}
}

type strictBody struct {
	Name string `json:"name"`
	N    int    `json:"n"`
}

func (b *strictBody) Validate() error {
	if b.Name == "" {
		return errors.New("name is required")
	}
	return nil
}

func TestReadJSONStrict(t *testing.T) {
	read := func(body string, optional bool, limit int64) (strictBody, error) {
		var v strictBody
		req := httptest.NewRequest("POST", "/", strings.NewReader(body))
		if optional {
			return v, ReadJSONStrictOptional(req, limit, &v)
		}
		return v, ReadJSONStrict(req, limit, &v)
	}
	if v, err := read(`{"name":"a","n":2}`, false, 100); err != nil || v.N != 2 {
		t.Fatalf("a good body: %v", err)
	}
	for name, c := range map[string]struct {
		body string
		want string
	}{
		"unknown field": {`{"name":"a","nmae":1}`, `unknown field "nmae"`},
		"invalid":       {`{"n":1}`, "name is required"},
		"empty":         {``, "empty"},
		"trailing data": {`{"name":"a"} {"name":"b"}`, "after the JSON value"},
		"wrong type":    {`{"name":1}`, "bad JSON body"},
		"not JSON":      {`name`, "bad JSON body"},
	} {
		if _, err := read(c.body, false, 100); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want an error with %q", name, err, c.want)
		}
	}
	if _, err := read(`{"name":"abcdef"}`, false, 5); !errors.Is(err, ErrTooLarge) {
		t.Errorf("over the limit: %v", err)
	}
	if _, err := read(`{"name":"abcde"}`, false, 16); err != nil {
		t.Errorf("exactly at the limit: %v", err)
	}
	// An empty body is "no fields", and is still validated.
	if _, err := read(``, true, 100); err == nil || !strings.Contains(err.Error(), "name is required") {
		t.Errorf("optional empty body is validated: %v", err)
	}
	var none struct{ A int }
	if err := ReadJSONStrictOptional(httptest.NewRequest("PUT", "/", nil), 10, &none); err != nil {
		t.Errorf("an optional body, left out: %v", err)
	}
}

func TestWriteBodyError(t *testing.T) {
	for err, want := range map[error]int{errors.New("bad"): 400, ErrTooLarge: 413} {
		rec := httptest.NewRecorder()
		WriteBodyError(rec, err)
		if rec.Code != want || rec.Header().Get("X-Warren-Error") == "" {
			t.Errorf("%v: %d %q, want %d", err, rec.Code, rec.Header().Get("X-Warren-Error"), want)
		}
	}
}

func TestMuxRemembersPatterns(t *testing.T) {
	m := NewMux()
	m.HandleFunc("GET /a", func(http.ResponseWriter, *http.Request) {})
	m.Handle("POST /b/{id}", http.NotFoundHandler())
	if got := strings.Join(m.Patterns(), ","); got != "GET /a,POST /b/{id}" {
		t.Fatalf("patterns %q", got)
	}
	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, httptest.NewRequest("POST", "/b/1", nil))
	if rec.Code != 404 {
		t.Fatalf("a registered handler is served: %d", rec.Code)
	}
}

func TestWantUpgrade(t *testing.T) {
	rec := httptest.NewRecorder()
	if WantUpgrade(rec, httptest.NewRequest("POST", "/", nil), "warren-stream") || rec.Code != 400 {
		t.Fatalf("no header: %d", rec.Code)
	}
	req := httptest.NewRequest("POST", "/", nil)
	req.Header.Set("Upgrade", "Warren-Stream")
	if !WantUpgrade(httptest.NewRecorder(), req, "warren-stream") {
		t.Fatal("the header is compared without case")
	}
}

func TestReadJSONLenientValidates(t *testing.T) {
	read := func(body string, limit int64) (strictBody, error) {
		var v strictBody
		return v, ReadJSONLenient(httptest.NewRequest("POST", "/", strings.NewReader(body)), limit, &v)
	}
	if v, err := read(`{"name":"a","n":2,"from_the_future":{"x":1}}`, 100); err != nil || v.N != 2 {
		t.Fatalf("unknown fields are ignored: %v", err)
	}
	for name, c := range map[string]struct{ body, want string }{
		"invalid":       {`{"extra":1}`, "name is required"},
		"empty":         {``, "empty"},
		"trailing data": {`{"name":"a"} {}`, "after the JSON value"},
		"wrong type":    {`{"name":1}`, "bad JSON body"},
	} {
		if _, err := read(c.body, 100); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %q", name, err, c.want)
		}
	}
	if _, err := read(`{"name":"abcdef"}`, 5); !errors.Is(err, ErrTooLarge) {
		t.Errorf("over the limit: %v", err)
	}
	var none struct{ A int }
	if err := ReadJSONLenientOptional(httptest.NewRequest("PUT", "/", nil), 10, &none); err != nil {
		t.Errorf("an optional body, left out: %v", err)
	}
}

// endlessHeaders answers on c with a 101 status line and then headers that
// never end, either as many lines or as one line that never ends. It returns
// a counter of the bytes the other side has read.
func endlessHeaders(c net.Conn, oneLine bool) *atomic.Int64 {
	var sent atomic.Int64
	go func() {
		defer c.Close()
		go func() { _, _ = io.Copy(io.Discard, c) }() // the request
		head := "HTTP/1.1 101 Switching Protocols\r\nUpgrade: x\r\nX-Pad: "
		n, err := io.WriteString(c, head)
		sent.Add(int64(n))
		chunk := strings.Repeat("a", 1000) + "\r\nX-Pad: "
		if oneLine {
			chunk = strings.Repeat("a", 1000)
		}
		for err == nil {
			n, err = io.WriteString(c, chunk)
			sent.Add(int64(n))
		}
	}()
	return &sent
}

// A far side that sends headers without end (another member, a sandboxed
// Child) makes Dial fail at MaxHeaderBytes, not buffer until its deadline
// or until memory runs out.
func TestDialBoundsResponseHeaders(t *testing.T) {
	for name, oneLine := range map[string]bool{"many headers": false, "one endless line": true} {
		t.Run(name, func(t *testing.T) {
			client, server := net.Pipe()
			defer client.Close()
			sent := endlessHeaders(server, oneLine)
			_ = client.SetDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok deadline passed to product code, scaled
			req, _ := http.NewRequest("POST", "http://warren/v1/stream", nil)
			_, _, err := Dial(client, req, "x")
			if err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("Dial = %v, want it to give up at the header limit", err)
			}
			// net.Pipe is unbuffered: what was sent is what Dial read.
			if got := sent.Load(); got > MaxHeaderBytes+4096 {
				t.Fatalf("Dial read %d bytes of headers, limit %d", got, MaxHeaderBytes)
			}
		})
	}
}

// AcceptConn and DialConn put back what they read past the message, so the
// first Read of the connection returns it.
func TestAcceptConnAndDialConnKeepBufferedBytes(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan string, 1)
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := AcceptConn(w, r, "x-proto", func(c *own.Conn) http.Header {
			return http.Header{"X-Buffered": {strconv.Itoa(c.Buffered())}}
		})
		if err != nil {
			got <- err.Error()
			return
		}
		defer c.Close()
		// What the server sends with the 101 reaches the client in the same
		// segment as the answer.
		_, _ = c.Write([]byte("from the server"))
		b := make([]byte, len("from the client"))
		if _, err := io.ReadFull(c, b); err != nil {
			got <- err.Error()
			return
		}
		got <- string(b)
	})}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })

	raw, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	c := own.Wrap(raw)
	defer c.Close()
	// The client's first bytes follow the request in one write, so the server
	// holds them past it.
	req := "GET / HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: x-proto\r\n\r\nfrom the client"
	if _, err := io.WriteString(raw, req); err != nil {
		t.Fatal(err)
	}
	resp, br, err := ReadResponse(c, &http.Request{Method: "GET"})
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols || resp.Header.Get("X-Buffered") == "" {
		t.Fatalf("answer %d, headers %v", resp.StatusCode, resp.Header)
	}
	c.Unread(br)
	b := make([]byte, len("from the server"))
	if _, err := io.ReadFull(c, b); err != nil || string(b) != "from the server" {
		t.Fatalf("client read %q, %v", b, err)
	}
	if v, _ := testwait.Recv(t, got, "the server to read"); v != "from the client" {
		t.Fatalf("server read %q", v)
	}
}

func TestDialConnReadsTheAnswerAndPutsBackWhatFollows(t *testing.T) {
	a, b := conntest.SocketPair(t)
	go func() {
		_, _ = io.WriteString(b, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: x-proto\r\n\r\nrest")
	}()
	c := own.Wrap(a)
	t.Cleanup(func() { _ = c.Close() })
	req, _ := http.NewRequest("GET", "http://warren/", nil)
	resp, err := DialConn(c, req, "x-proto")
	if err != nil || resp.StatusCode != 101 {
		t.Fatalf("DialConn = %v, %v", resp, err)
	}
	got := make([]byte, 4)
	if _, err := io.ReadFull(c, got); err != nil || string(got) != "rest" {
		t.Fatalf("read %q, %v", got, err)
	}
}

func TestDialConnRefusalIsAnError(t *testing.T) {
	a, b := conntest.SocketPair(t)
	go func() {
		_, _ = io.WriteString(b, "HTTP/1.1 429 Too Many Requests\r\nX-Warren-Error: busy\r\nContent-Length: 0\r\n\r\n")
	}()
	c := own.Wrap(a)
	t.Cleanup(func() { _ = c.Close() })
	req, _ := http.NewRequest("GET", "http://warren/", nil)
	if _, err := DialConn(c, req, "x-proto"); !IsCode(err, "busy") {
		t.Fatalf("DialConn = %v, want the busy refusal", err)
	}
}

// A server that serves one connection with httpx.ServeOne holds it as an
// *own.Conn, so a hijack gets that handle, not a second owner.
func TestAcceptConnOfAHijackedOwnConn(t *testing.T) {
	mine, far := conntest.SocketPair(t)
	c := own.Wrap(mine)
	accepted := make(chan *own.Conn, 1)
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		oc, err := AcceptConn(w, r, "x-proto", nil)
		if err != nil {
			t.Error(err)
			close(accepted)
			return
		}
		accepted <- oc
	})
	served := make(chan error, 1)
	go func() { served <- httpx.ServeOne(context.Background(), &http.Server{Handler: h}, c) }()
	if _, err := io.WriteString(far, "GET / HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: x-proto\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	oc, _ := testwait.Recv(t, accepted, "the accept")
	if oc != c {
		t.Fatalf("AcceptConn returned a different handle than the server's")
	}
	_ = oc.Close()
	testwait.Recv(t, served, "ServeOne to end")
}

// CloseWrite falls back to Close for a connection that cannot half close,
// also when it is an *own.Conn that says so with ErrUnsupported.
func TestCloseWriteFallsBackToClose(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	c := own.Wrap(a)
	if err := CloseWrite(c); err != nil {
		t.Fatal(err)
	}
	testwait.Closed(t, c.Done(), "the connection to be closed")
}
