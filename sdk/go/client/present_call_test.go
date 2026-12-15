package client

import (
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func TestPresentEnded(t *testing.T) {
	t0 := time.Unix(100, 0)
	for _, c := range []struct {
		name           string
		held           time.Duration
		tail           string
		wantHeld, repl bool
	}{
		{"held", presentHeld + time.Millisecond, "", true, false},
		{"at once", 0, "", false, false},
		{"just short", presentHeld, "", false, false},
		{"replaced", time.Minute, `{"ended":"replaced"}` + "\n", true, true},
	} {
		held, repl := presentEnded(t0, t0.Add(c.held), []byte(c.tail))
		if held != c.wantHeld || repl != c.repl {
			t.Errorf("%s: held %v replaced %v, want %v %v", c.name, held, repl, c.wantHeld, c.repl)
		}
	}
}

// tap tells when the client first reads a response body.
type tap struct {
	http.RoundTripper
	reading chan struct{}
}

type tapBody struct {
	io.ReadCloser
	once    sync.Once
	reading chan struct{}
}

func (t tap) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := t.RoundTripper.RoundTrip(r)
	if err == nil {
		resp.Body = &tapBody{ReadCloser: resp.Body, reading: t.reading}
	}
	return resp, err
}

func (b *tapBody) Read(p []byte) (int, error) {
	b.once.Do(func() { b.reading <- struct{}{} })
	return b.ReadCloser.Read(p)
}

// Present measures how long a presence held when its body has ended, not when
// the answer came: Warren answers 200 at once and holds the body. The clock is
// fake and moves only when the server ends the third presence, after the
// client began reading its body, so a measurement taken at the answer sees
// no time pass and the schedule keeps growing instead of going back to its
// fast wait.
func TestPresentMeasuresHoldAtTheEndOfTheBody(t *testing.T) {
	dir, err := os.MkdirTemp("", "wf") // under TMPDIR, which is kept short for the socket path limit
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	ln, err := net.Listen("unix", filepath.Join(dir, "service.sock"))
	if err != nil {
		t.Fatal(err)
	}
	reading := make(chan struct{}, 1)
	var offset, rounds atomic.Int64
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		select {
		case <-reading: // the client is reading the body
		case <-r.Context().Done():
			return // the test ended while the client had not read yet
		}
		if rounds.Add(1) == 3 {
			offset.Store(int64(10 * presentHeld))
		}
	})}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	c, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	c.hc.Transport = tap{c.hc.Transport, reading}

	base := time.Unix(1000, 0)
	waits := make(chan time.Duration, 8)
	oldNow, oldAfter := now, after
	t.Cleanup(func() { now, after = oldNow, oldAfter })
	now = func() time.Time { return base.Add(time.Duration(offset.Load())) }
	after = func(d time.Duration) <-chan time.Time {
		select {
		case waits <- d:
		default:
		}
		ch := make(chan time.Time, 1)
		ch <- base
		return ch
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Present(ctx, nil) }()
	var got [3]time.Duration
	for i := range got {
		got[i], _ = testwait.Recv(t, waits, "a wait of Present")
	}
	cancel()
	testwait.Recv(t, done, "Present to return")
	// Jitter is within 30%: 100 ms, 200 ms, then 100 ms again, not 400 ms.
	for i, want := range []time.Duration{100, 200, 100} {
		want *= time.Millisecond
		if got[i] < want*7/10 || got[i] > want*13/10 {
			t.Fatalf("waits %v, want about 100ms, 200ms, 100ms", got)
		}
	}
}
