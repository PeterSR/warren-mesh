package client_test

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/client"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/conntest"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// fake serves handler on a component dir's service.sock, like Warren would.
func fake(t *testing.T, h http.Handler) *client.Client {
	c, _ := fakeAt(t, h)
	return c
}

// fakeAt is fake that also says the path of the service.sock it serves.
func fakeAt(t *testing.T, h http.Handler) (*client.Client, string) {
	dir, _ := os.MkdirTemp("", "wf") // under TMPDIR, which is kept short for the socket path limit
	t.Cleanup(func() { os.RemoveAll(dir) })
	ln, err := net.Listen("unix", filepath.Join(dir, "service.sock"))
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: h}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	c, _ := client.New(dir)
	return c, filepath.Join(dir, "service.sock")
}

func TestPresentReturnsA4xx(t *testing.T) {
	c := fake(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(400)
		io.WriteString(w, `{"error":"bad-request","detail":"bad protocol"}`)
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := c.Present(ctx, []string{"x"})
	var e *client.Error
	if !errors.As(err, &e) || e.Status != 400 {
		t.Fatalf("got %v", err)
	}
}

func TestPresentRetriesA503(t *testing.T) {
	var n atomic.Int32
	c := fake(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) < 2 {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	if err := c.Present(ctx, nil); !errors.Is(err, context.DeadlineExceeded) || n.Load() < 2 {
		t.Fatalf("got %v after %d tries", err, n.Load())
	}
}

// A presence that ended is renewed. The pace is TestPresentWait's.
func TestPresentRenewsAfterItEnds(t *testing.T) {
	var n atomic.Int32
	c := fake(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
		if n.Add(1) == 1 {
			return // ends at once, as when Warren stops
		}
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Present(ctx, nil) }()
	testwait.For(t, "the presence to be asked for again", func() bool { return n.Load() >= 2 })
	cancel()
	testwait.Recv(t, done, "Present to return")
}

func TestDialHonoursCancelWithoutDeadline(t *testing.T) {
	arrived := make(chan struct{}, 1)
	c := fake(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { arrived <- struct{}{}; <-r.Context().Done() }))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// The cancel lands once the request is at the server, so Dial is inside
	// its step, waiting for an answer that never comes.
	go func() { <-arrived; cancel() }()
	done := make(chan error, 1)
	go func() { _, err := c.Dial(ctx, "x@y", ""); done <- err }()
	if err, _ := testwait.Recv(t, done, "Dial to honour cancellation"); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
}

// DialURL is only another way to write the address: Warren gets the same
// headers, and a bad URL never gets to Warren.
func TestDialURL(t *testing.T) {
	seen := make(chan [2]string, 1)
	var requests atomic.Int32
	c := fake(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		seen <- [2]string{r.Header.Get("X-Warren-To"), r.Header.Get("X-Warren-Protocol")}
		w.WriteHeader(403) // the headers are all this test needs
	}))
	ctx := context.Background()
	for _, address := range []string{"chat@server", "chat@researcher.server", "chat@ed25519:zjDWVm0-zGKwbioRMbSobj04vN8DUMsq1vyj6LiQZyM"} {
		c.Dial(ctx, address, "chat/1")
		plain, _ := testwait.Recv(t, seen, "the request of Dial")
		for _, scheme := range []string{"warren:", "warren://"} {
			c.DialURL(ctx, scheme+address, "chat/1")
			url, _ := testwait.Recv(t, seen, "the request of DialURL")
			if url != plain || url != [2]string{address, "chat/1"} {
				t.Errorf("%s%s: DialURL sent %q, Dial sent %q", scheme, address, url, plain)
			}
		}
	}
	before := requests.Load()
	if conn, err := c.DialURL(ctx, "warren:chat@server[tcp]", "chat/1"); err == nil || conn != nil {
		t.Errorf("bad URL: conn %v, error %v", conn, err)
	}
	if n := requests.Load() - before; n != 0 {
		t.Errorf("a bad URL reached the server %d times", n)
	}
}

func TestListenFuncRefuses(t *testing.T) {
	dir, _ := os.MkdirTemp("", "wl")
	t.Cleanup(func() { os.RemoveAll(dir) })
	c, _ := client.New(dir)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	handled := make(chan *client.Stream, 1)
	go c.ListenFunc(ctx, func(from, proto string) (int, string) {
		if from == "bad@x" {
			return 403, "not you"
		}
		return 0, ""
	}, func(s *client.Stream) { handled <- s })
	testwait.For(t, "in.sock", func() bool {
		_, err := os.Stat(filepath.Join(dir, client.DefaultInstance, "in.sock"))
		return err == nil
	})
	try := func(from string) (int, error) {
		conn, err := net.Dial("unix", filepath.Join(dir, client.DefaultInstance, "in.sock"))
		if err != nil {
			return 0, err
		}
		defer conn.Close()
		req, _ := http.NewRequest("POST", "http://warren/v1/stream", nil)
		req.Header.Set("X-Warren-From", from)
		req.Header.Set("X-Warren-Stream", "0123456789abcdef")
		req.Header.Set("Connection", "Upgrade")
		req.Header.Set("Upgrade", "warren-stream")
		req.Write(conn)
		resp, err := http.ReadResponse(bufio.NewReader(conn), req)
		if err != nil {
			return 0, err
		}
		return resp.StatusCode, nil
	}
	if st, err := try("bad@x"); err != nil || st != 403 {
		t.Fatalf("refused stream: %d %v", st, err)
	}
	if st, err := try("ok@x"); err != nil || st != 101 {
		t.Fatalf("accepted stream: %d %v", st, err)
	}
	s := <-handled
	defer s.Close()
	if s.From != "ok@x" || s.ID != "0123456789abcdef" {
		t.Fatalf("stream %+v", s)
	}
}

func TestRedial(t *testing.T) {
	var n atomic.Int32
	c := fake(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) > 3 {
			w.Header().Set("X-Warren-Error", "refused")
			w.WriteHeader(403)
			io.WriteString(w, `{"error":"refused","detail":"no"}`)
			return
		}
		hj, _, _ := http.NewResponseController(w).Hijack()
		io.WriteString(hj, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: warren-stream\r\n\r\n")
		hj.Close() // the stream is cut, as by a restart
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var used atomic.Int32
	err := c.Redial(ctx, "x@y", "", func(net.Conn) error { used.Add(1); return nil })
	var e *client.Error
	if !errors.As(err, &e) || e.Status != 403 || used.Load() != 3 {
		t.Fatalf("got %v after %d streams", err, used.Load())
	}
}

// A stream that held for 10 s (by the clock, which moves only while use runs)
// is redialled at once; one that did not waits the backoff (a new Redial
// starts at 200 ms). Without the rule a target that accepts and closes at
// once would be dialled with no wait at all.
func TestRedialHeldRule(t *testing.T) {
	for _, c := range []struct {
		name string
		move time.Duration
		want time.Duration // after the pinned jitter
	}{{"held", 11 * time.Second, 0}, {"short", time.Second, 140 * time.Millisecond}} {
		t.Run(c.name, func(t *testing.T) {
			defer client.PinJitterLow()()
			var offset atomic.Int64
			base := time.Unix(1000, 0)
			defer client.SetClock(func() time.Time { return base.Add(time.Duration(offset.Load())) })()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			waits := make(chan time.Duration, 1)
			defer client.RecordWaits(func(d time.Duration) {
				select {
				case waits <- d:
				default:
				}
				cancel()
			})()
			cl := fake(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hj, _, _ := http.NewResponseController(w).Hijack()
				io.WriteString(hj, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: warren-stream\r\n\r\n")
				hj.Close()
			}))
			err := cl.Redial(ctx, "x@y", "", func(net.Conn) error { offset.Add(int64(c.move)); return nil })
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("got %v", err)
			}
			if got := <-waits; got != c.want {
				t.Fatalf("wait %v, want %v", got, c.want)
			}
		})
	}
}

// A 403 unendorsed is retried, and the wait between its tries has a floor;
// any other 403 ends Redial.
func TestRedialUnendorsed(t *testing.T) {
	floor := time.Second
	defer client.SetUnendorsedWait(floor)()
	defer client.PinJitterLow()()
	var mu sync.Mutex
	var waits []time.Duration
	defer client.RecordWaits(func(d time.Duration) {
		mu.Lock()
		waits = append(waits, d)
		mu.Unlock()
	})()
	var n atomic.Int32
	c := fake(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) <= 3 {
			w.Header().Set("X-Warren-Error", "unendorsed")
			w.WriteHeader(403)
			io.WriteString(w, `{"error":"unendorsed","detail":"not yet"}`)
			return
		}
		hj, _, _ := http.NewResponseController(w).Hijack()
		io.WriteString(hj, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: warren-stream\r\n\r\n")
		hj.Close()
	}))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err := c.Redial(ctx, "x@y", "", func(net.Conn) error { cancel(); return nil })
	if !errors.Is(err, context.Canceled) || n.Load() != 4 {
		t.Fatalf("got %v after %d dials", err, n.Load())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(waits) < 3 {
		t.Fatalf("waits %v", waits)
	}
	for _, w := range waits[:3] {
		if w < floor {
			t.Fatalf("waits %v: want each >= %v", waits, floor)
		}
	}
}

// The floor is for the sleep after an unendorsed answer only: a later 503
// waits the normal backoff, not an inflated one.
func TestRedialUnendorsedFloorIsNotSticky(t *testing.T) {
	floor := 5 * time.Second
	defer client.SetUnendorsedWait(floor)()
	defer client.PinJitterLow()()
	var mu sync.Mutex
	var waits []time.Duration
	defer client.RecordWaits(func(d time.Duration) {
		mu.Lock()
		waits = append(waits, d)
		mu.Unlock()
	})()
	var n atomic.Int32
	c := fake(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch n.Add(1) {
		case 1, 2:
			w.Header().Set("X-Warren-Error", "unendorsed")
			w.WriteHeader(403)
			io.WriteString(w, `{"error":"unendorsed","detail":"not yet"}`)
		case 3:
			w.Header().Set("X-Warren-Error", "offline")
			w.WriteHeader(503)
			io.WriteString(w, `{"error":"offline","detail":"down"}`)
		default:
			hj, _, _ := http.NewResponseController(w).Hijack()
			io.WriteString(hj, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: warren-stream\r\n\r\n")
			hj.Close()
		}
	}))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err := c.Redial(ctx, "x@y", "", func(net.Conn) error { cancel(); return nil })
	if !errors.Is(err, context.Canceled) || n.Load() != 4 {
		t.Fatalf("got %v after %d dials", err, n.Load())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(waits) < 3 || waits[0] < floor || waits[1] < floor || waits[2] >= floor {
		t.Fatalf("waits %v: want two >= %v, then a normal one below it", waits, floor)
	}
}

// Dial returns the unendorsed refusal as it is.
func TestDialUnendorsed(t *testing.T) {
	c := hijacked(t, "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nX-Warren-Error: unendorsed\r\n\r\n", nil, true)
	_, err := c.Dial(context.Background(), "x@y", "")
	var e *client.Error
	if !errors.As(err, &e) || e.Status != 403 || e.Code != client.CodeUnendorsed {
		t.Fatalf("got %v", err)
	}
}

// hijacked answers a Dial with raw bytes on the hijacked connection. The
// connection goes to far, for the test to look at (and close); with
// closeAfter the server closes it right after its write.
func hijacked(t *testing.T, answer string, far chan<- net.Conn, closeAfter bool) *client.Client {
	c, _ := hijackedAt(t, answer, far, closeAfter)
	return c
}

// hijackedAt is hijacked that also says the path of the service socket.
func hijackedAt(t *testing.T, answer string, far chan<- net.Conn, closeAfter bool) (*client.Client, string) {
	return fakeAt(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hj, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			return
		}
		io.WriteString(hj, answer)
		if closeAfter {
			hj.Close()
		}
		if far != nil {
			far <- hj
		}
	}))
}

// Bytes the server sends in the same write as the 101 are the stream's
// first bytes. The server closes right after its write, so bytes the dial
// lost show at once as a short read.
func TestDialKeepsBytesBehind101(t *testing.T) {
	c := hijacked(t, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: warren-stream\r\n\r\nhello", nil, true)
	s, err := c.Dial(context.Background(), "x@y", "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	b := make([]byte, 5)
	if _, err := io.ReadFull(s, b); err != nil || string(b) != "hello" {
		t.Fatalf("read %q, %v", b, err)
	}
}

// A refused Dial closes its connection: by the time it returns, the far side
// has the end of the stream, not an open connection.
func TestDialRefusalCloses(t *testing.T) {
	far := make(chan net.Conn, 1)
	c := hijacked(t, "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nX-Warren-Error: refused\r\n\r\n", far, false)
	_, err := c.Dial(context.Background(), "x@y", "")
	var e *client.Error
	if !errors.As(err, &e) || e.Code != "refused" {
		t.Fatalf("got %v", err)
	}
	fc, _ := testwait.Recv(t, far, "the hijacked connection")
	defer fc.Close()
	_, err = conntest.DrainNow(fc)
	if errors.Is(err, errors.ErrUnsupported) {
		t.Skip("no non-blocking read here")
	}
	if err != io.EOF {
		t.Fatalf("far side after the refusal: %v, want EOF (the connection is still open)", err)
	}
}

// A 101 that does not switch to warren-stream is a refusal that Redial
// does not retry.
func TestDialBareUpgradeIsNotRetryable(t *testing.T) {
	var n atomic.Int32
	c := fake(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		hj, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			return
		}
		defer hj.Close()
		io.WriteString(hj, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\n\r\n")
	}))
	_, err := c.Dial(context.Background(), "x@y", "")
	var e *client.Error
	if !errors.As(err, &e) || e.Status != 101 || e.Code != "bad-upgrade" {
		t.Fatalf("got %v", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- c.Redial(context.Background(), "x@y", "", func(net.Conn) error { return nil })
	}()
	err, _ = testwait.Recv(t, done, "Redial to give up")
	if !errors.As(err, &e) || n.Load() != 2 {
		t.Fatalf("Redial: %v after %d opens", err, n.Load())
	}
}

// A refusal with no code of its own carries the status text, from every
// call alike.
func TestRefusalWithoutCodeIsTheStatusText(t *testing.T) {
	c := fake(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(502) }))
	_, err := c.Self(context.Background())
	var e *client.Error
	if !errors.As(err, &e) || e.Status != 502 || e.Code != "Bad Gateway" {
		t.Fatalf("Self: %v", err)
	}
	_, err = c.Dial(context.Background(), "x@y", "")
	if !errors.As(err, &e) || e.Status != 502 || e.Code != "Bad Gateway" {
		t.Fatalf("Dial: %v", err)
	}
}
