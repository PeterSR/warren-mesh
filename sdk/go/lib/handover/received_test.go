//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package handover

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"reflect"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// slack is how late past its deadline an operation may end before the test
// calls it stuck. A stuck one never ends, so this only bounds a failure.
const slack = 2 * time.Second

func inFlightFor(d time.Duration) { time.Sleep(d) } // testwait:ok the operation must be asleep in the kernel before the flag is set again

// The attack: clear O_NONBLOCK, wait until Warren's read is waiting, set it
// again. The deadline must still end the read on time.
func TestReadDeadlineSurvivesFlagToggling(t *testing.T) {
	for _, restore := range []bool{true, false} {
		name := "never restored"
		if restore {
			name = "restored"
		}
		t.Run(name, func(t *testing.T) {
			got, _, set := handedOverFlag(t)
			set(true)
			res := make(chan error, 1)
			start := time.Now()
			_ = got.SetReadDeadline(start.Add(200 * time.Millisecond)) // testwait:ok the deadline under test
			go func() { _, err := got.Read(make([]byte, 1)); res <- err }()
			inFlightFor(20 * time.Millisecond)
			if restore {
				set(false)
			}
			select {
			case err := <-res:
				if !isTimeout(err) || !errors.Is(err, os.ErrDeadlineExceeded) {
					t.Fatalf("read: %v, want a deadline timeout", err)
				}
				var oe *net.OpError
				if !errors.As(err, &oe) || oe.Op != "read" {
					t.Fatalf("read error is %T %v, want a *net.OpError for read", err, err)
				}
				if d := time.Since(start); d > 200*time.Millisecond+slack/2 {
					t.Fatalf("read ended after %v, want about 200ms", d)
				}
			case <-time.After(slack): // testwait:ok bounds a read that is stuck
				t.Fatal("read with a 200ms deadline is stuck")
			}
		})
	}
}

// The same for a write into a full send buffer.
func TestWriteDeadlineSurvivesFlagToggling(t *testing.T) {
	for _, restore := range []bool{true, false} {
		name := "never restored"
		if restore {
			name = "restored"
		}
		t.Run(name, func(t *testing.T) {
			got, _, set := handedOverFlag(t)
			set(true)
			_ = got.SetWriteDeadline(time.Now().Add(300 * time.Millisecond)) // testwait:ok the deadline under test
			res := make(chan error, 1)
			start := time.Now()
			go func() {
				buf := make([]byte, 1<<16)
				for { // the far end reads nothing: the buffers fill, then a write waits
					if _, err := got.Write(buf); err != nil {
						res <- err
						return
					}
				}
			}()
			// The buffers hold a few MiB at most; wait until the write is stuck.
			time.Sleep(150 * time.Millisecond) // testwait:ok the write must be asleep before the flag is set again
			if restore {
				set(false)
			}
			select {
			case err := <-res:
				if !isTimeout(err) || !errors.Is(err, os.ErrDeadlineExceeded) {
					t.Fatalf("write: %v, want a deadline timeout", err)
				}
				if d := time.Since(start); d > 300*time.Millisecond+slack/2 {
					t.Fatalf("write ended after %v, want about 300ms", d)
				}
			case <-time.After(slack): // testwait:ok bounds a write that is stuck
				t.Fatal("write with a 300ms deadline is stuck")
			}
		})
	}
}

// A flag toggled continuously while data flows loses and corrupts nothing.
func TestDataFlowsWhileFlagToggles(t *testing.T) {
	got, far, set := handedOverFlag(t)
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for b := true; ; b = !b {
			select {
			case <-stop:
				return
			default:
				set(b)
			}
		}
	}()
	defer func() { close(stop); <-done }()
	want := bytes.Repeat([]byte("0123456789abcdef"), 1<<16) // 1 MiB
	res := make(chan error, 1)
	go func() { _, err := got.Write(want); res <- err }()
	have := make([]byte, len(want))
	_ = far.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read whose bytes are written
	if _, err := io.ReadFull(far, have); err != nil {
		t.Fatal(err)
	}
	if err, _ := testwait.Recv(t, res, "the write to finish"); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(have, want) {
		t.Fatal("the bytes differ")
	}
}

// Read and Write report what net.Conn does: the end of the stream is io.EOF,
// an empty buffer is not an end, a peer that is gone is an error, and the
// half closes work.
func TestReceivedMapsResultsAsNetConnDoes(t *testing.T) {
	t.Run("eof", func(t *testing.T) {
		got, far, _ := handedOver(t)
		_ = far.Close()
		if n, err := got.Read(make([]byte, 4)); n != 0 || err != io.EOF {
			t.Fatalf("read: %d, %v, want 0, io.EOF", n, err)
		}
	})
	t.Run("empty buffers", func(t *testing.T) {
		got, _, _ := handedOver(t)
		if n, err := got.Read(nil); n != 0 || err != nil {
			t.Fatalf("empty read: %d, %v", n, err)
		}
		if n, err := got.Write(nil); n != 0 || err != nil {
			t.Fatalf("empty write: %d, %v", n, err)
		}
	})
	t.Run("write to a closed peer", func(t *testing.T) {
		got, far, _ := handedOver(t)
		_ = far.Close()
		var err error
		for range 100 {
			if _, err = got.Write([]byte("x")); err != nil {
				break
			}
			time.Sleep(5 * time.Millisecond) // testwait:ok the reset takes a moment to arrive
		}
		var oe *net.OpError
		if !errors.As(err, &oe) || oe.Op != "write" || isTimeout(err) {
			t.Fatalf("write: %v, want a write OpError that is not a timeout", err)
		}
	})
	t.Run("after close", func(t *testing.T) {
		got, _, _ := handedOver(t)
		_ = got.Close()
		if _, err := got.Read(make([]byte, 1)); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("read: %v, want net.ErrClosed", err)
		}
		if _, err := got.Write([]byte("x")); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("write: %v, want net.ErrClosed", err)
		}
	})
	t.Run("half close", func(t *testing.T) {
		got, far, _ := handedOver(t)
		if err := got.(interface{ CloseWrite() error }).CloseWrite(); err != nil {
			t.Fatal(err)
		}
		_ = far.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends at the half close
		if _, err := far.Read(make([]byte, 1)); err != io.EOF {
			t.Fatalf("far read: %v, want io.EOF", err)
		}
		if _, err := far.Write([]byte("z")); err != nil {
			t.Fatal(err)
		}
		b := make([]byte, 1)
		if _, err := io.ReadFull(got, b); err != nil || b[0] != 'z' {
			t.Fatalf("read after CloseWrite: %q, %v", b, err)
		}
		if err := got.(interface{ CloseRead() error }).CloseRead(); err != nil {
			t.Fatal(err)
		}
	})
}

// io.Copy works through the wrapper in both directions, with a large write
// that needs several system calls.
func TestReceivedIOCopy(t *testing.T) {
	got, far, _ := handedOver(t)
	want := bytes.Repeat([]byte("warren"), 1<<20) // 6 MiB
	res := make(chan error, 1)
	go func() {
		_, err := io.Copy(got, bytes.NewReader(want))
		_ = got.(interface{ CloseWrite() error }).CloseWrite()
		res <- err
	}()
	_ = far.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a copy whose bytes are written
	have, err := io.ReadAll(far)
	if err != nil || !bytes.Equal(have, want) {
		t.Fatalf("far got %d bytes, %v", len(have), err)
	}
	if err, _ := testwait.Recv(t, res, "the copy to finish"); err != nil {
		t.Fatal(err)
	}
	var back bytes.Buffer
	cp := make(chan error, 1)
	go func() { _, err := io.Copy(&back, got); cp <- err }()
	if _, err := far.Write(want[:1<<20]); err != nil {
		t.Fatal(err)
	}
	_ = far.Close()
	if err, _ := testwait.Recv(t, cp, "the copy out to finish"); err != nil || !bytes.Equal(back.Bytes(), want[:1<<20]) {
		t.Fatalf("copy out: %d bytes, %v", back.Len(), err)
	}
}

// BenchmarkReceivedThroughput moves 64 MiB one way through a handed-over
// socket, against the same socket read and written as a plain *net.TCPConn.
// (Leaks leaves the collector alone while benchmarks run, so the timings pay
// for it as before.)
func BenchmarkReceivedThroughput(b *testing.B) {
	for _, plain := range []bool{false, true} {
		name := "received"
		if plain {
			name = "plain"
		}
		b.Run(name, func(b *testing.B) {
			got, far, _ := handedOver(b)
			var c net.Conn = got
			if plain {
				c = got.(*received).Unwrap()
			}
			buf := make([]byte, 32<<10)
			const total = 64 << 20
			b.SetBytes(total)
			for range b.N {
				done := make(chan struct{})
				go func() {
					defer close(done)
					_, _ = io.CopyN(io.Discard, far, total)
				}()
				for sent := 0; sent < total; sent += len(buf) {
					if _, err := c.Write(buf); err != nil {
						b.Fatal(err)
					}
				}
				<-done
			}
		})
	}
}

// Copying between a received connection and a file cannot take the os
// package's splice or sendfile path, which would read and write the socket
// by its own flags: the RawConn it offers has no PollFD.
func TestReceivedHidesThePollFD(t *testing.T) {
	got, _, _ := handedOver(t)
	sc, ok := got.(syscall.Conn)
	if !ok {
		t.Fatal("no SyscallConn")
	}
	rc, err := sc.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := reflect.TypeOf(rc).MethodByName("PollFD"); ok {
		t.Fatalf("the RawConn (%T) exposes PollFD", rc)
	}
}

// A Read or a Write on a received socket allocates nothing: each direction
// reuses one prebuilt callback and its state.
func TestReceivedReadAndWriteDoNotAllocate(t *testing.T) {
	got, far, _ := handedOver(t)
	buf := make([]byte, 512)
	in := make([]byte, 512)
	if n := testing.AllocsPerRun(200, func() {
		if _, err := far.Write(in); err != nil { // far is a plain conn: no allocation either
			t.Fatal(err)
		}
		if _, err := io.ReadFull(got, buf); err != nil {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Errorf("Read allocates %v times per call, want 0", n)
	}

	drained := make(chan struct{})
	go func() {
		defer close(drained)
		sink := make([]byte, 4096)
		for {
			if _, err := far.Read(sink); err != nil {
				return
			}
		}
	}()
	if n := testing.AllocsPerRun(200, func() {
		if _, err := got.Write(buf); err != nil {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Errorf("Write allocates %v times per call, want 0", n)
	}
	_ = got.Close()
	testwait.Recv(t, drained, "the drain to end")
}
