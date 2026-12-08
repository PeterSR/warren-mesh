package own

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/conntest"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// owned is an owned connection over a socket pair, and the peer's end.
func owned(t *testing.T) (*Conn, net.Conn) {
	t.Helper()
	a, b := conntest.SocketPair(t)
	c := Wrap(a)
	t.Cleanup(func() { _ = c.Close() })
	return c, b
}

func isClosed(t *testing.T, far net.Conn) bool {
	t.Helper()
	_ = far.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that returns when the peer closes
	_, err := far.Read(make([]byte, 1))
	return err == io.EOF
}

func TestWrapOfAConnPanics(t *testing.T) {
	c, _ := owned(t)
	defer func() {
		if recover() == nil {
			t.Fatal("Wrap of an owned connection made a second owner without a word")
		}
	}()
	Wrap(c)
}

func TestKeepTwicePanics(t *testing.T) {
	c, _ := owned(t)
	_ = c.Keep()
	defer func() {
		if recover() == nil {
			t.Fatal("a second Keep on one handle made two owners")
		}
	}()
	c.Keep()
}

func TestReadAndWriteAfterInterruptOrCloseFail(t *testing.T) {
	for _, how := range []string{"Interrupt", "Close"} {
		for _, kind := range []string{"unix", "tcp"} {
			t.Run(how+"/"+kind, func(t *testing.T) {
				var c *Conn
				var far net.Conn
				if kind == "unix" {
					c, far = owned(t)
				} else {
					a, b := tcpPair(t)
					c, far = Wrap(a), b
					t.Cleanup(func() { _ = c.Close() })
				}
				if _, err := far.Write([]byte("buffered by the kernel")); err != nil {
					t.Fatal(err)
				}
				br := bufio.NewReader(c)
				if _, err := br.Peek(8); err != nil {
					t.Fatal(err)
				}
				c.Unread(br)
				if how == "Interrupt" {
					c.Interrupt()
				} else {
					_ = c.Close()
				}
				if n, err := c.Read(make([]byte, 64)); n != 0 || !errors.Is(err, ErrInterrupted) {
					t.Fatalf("Read after %s = %d, %v; want ErrInterrupted and no data", how, n, err)
				}
				if n, err := c.Write([]byte("x")); n != 0 || !errors.Is(err, ErrInterrupted) {
					t.Fatalf("Write after %s = %d, %v", how, n, err)
				}
			})
		}
	}
}

func TestOnCloseDuringCloseRunsAfterTheEarlierHooks(t *testing.T) {
	c, _ := owned(t)
	var order []string
	c.OnClose(func() { order = append(order, "first") })
	c.OnClose(func() {
		order = append(order, "second")
		c.OnClose(func() { order = append(order, "late") })
	})
	_ = c.Close()
	if got := strings.Join(order, ","); got != "second,first,late" {
		t.Fatalf("hooks ran %s, want second,first,late", got)
	}
}

func TestKeepMovesOwnership(t *testing.T) {
	t.Run("the old handle no longer closes", func(t *testing.T) {
		c, far := owned(t)
		k := c.Keep()
		c.CloseUnlessKept()
		if err := c.Close(); !errors.Is(err, ErrMoved) {
			t.Fatalf("Close on a moved handle = %v, want ErrMoved", err)
		}
		if _, err := k.Write([]byte("still open")); err != nil {
			t.Fatalf("the connection was closed by the old handle: %v", err)
		}
		b := make([]byte, 10)
		if _, err := io.ReadFull(far, b); err != nil || string(b) != "still open" {
			t.Fatalf("far end read %q, %v", b, err)
		}
		k.CloseUnlessKept()
		if !isClosed(t, far) {
			t.Fatal("the new handle's CloseUnlessKept did not close the connection")
		}
	})
	t.Run("a callee's defer closes what it was given and did not keep", func(t *testing.T) {
		// The case that the audit's design got wrong: the callee must see an
		// unmoved handle, or its deferred CloseUnlessKept is a no-op and the
		// connection leaks.
		c, far := owned(t)
		callee := func(h *Conn) { defer h.CloseUnlessKept() }
		callee(c.Keep())
		c.CloseUnlessKept() // the caller's defer, still a no-op
		if !isClosed(t, far) {
			t.Fatal("a refusing callee leaked the connection")
		}
	})
	t.Run("a chain of two", func(t *testing.T) {
		c, far := owned(t)
		k2 := c.Keep().Keep()
		c.CloseUnlessKept()
		if _, err := k2.Write([]byte("x")); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(far, make([]byte, 1)); err != nil {
			t.Fatal(err)
		}
		k2.CloseUnlessKept()
		if !isClosed(t, far) {
			t.Fatal("the last handle did not close")
		}
	})
}

func TestCloseRunsHooksLastAddedFirstAfterTheSocketIsClosed(t *testing.T) {
	c, far := owned(t)
	var order []string
	var socketClosedAtHook []bool
	hook := func(name string) func() {
		return func() {
			order = append(order, name)
			_, err := c.NetConn().Write([]byte("x"))
			socketClosedAtHook = append(socketClosedAtHook, err != nil)
		}
	}
	c.OnClose(hook("first"))
	c.OnClose(hook("second"))
	c.OnClose(hook("third"))
	_ = c.Close()
	_ = c.Close()
	if got := strings.Join(order, ","); got != "third,second,first" {
		t.Fatalf("hooks ran %s, want last added first, once", got)
	}
	for i, closed := range socketClosedAtHook {
		if !closed {
			t.Errorf("hook %d ran while the socket was open", i)
		}
	}
	if !isClosed(t, far) {
		t.Error("the socket was not closed")
	}
	// A hook added to a closed connection has nothing to wait for.
	ran := false
	c.OnClose(func() { ran = true })
	if !ran {
		t.Error("a hook added after Close never ran")
	}
}

func TestInterruptWakesAndNothingUndoesIt(t *testing.T) {
	for _, kind := range []string{"socket", "net.Pipe"} {
		t.Run(kind, func(t *testing.T) {
			var c *Conn
			if kind == "socket" {
				c, _ = owned(t)
			} else {
				a, b := net.Pipe()
				t.Cleanup(func() { _ = b.Close() })
				c = Wrap(a)
				t.Cleanup(func() { _ = c.Close() })
			}
			// The Read must be blocked, not just started, when Interrupt comes:
			// a Read that has not begun fails on the flag alone.
			read := conntest.BlockedRead(t, c)
			c.Interrupt()
			c.Interrupt() // idempotent
			err, _ := testwait.Recv(t, read, "an interrupted Read to return")
			if !errors.Is(err, ErrInterrupted) || !errors.Is(err, net.ErrClosed) {
				t.Fatalf("interrupted Read = %v, want ErrInterrupted (a closed connection), never io.EOF", err)
			}
			testwait.Closed(t, c.Done(), "Done after Interrupt")
			// A deadline cannot undo it, and nothing is freed.
			if err := c.SetDeadline(time.Time{}); err != nil {
				t.Fatal(err)
			}
			again := make(chan error, 1)
			go func() { _, err := c.Read(make([]byte, 1)); again <- err }()
			if err, _ := testwait.Recv(t, again, "a Read after SetDeadline(zero) to end"); !errors.Is(err, ErrInterrupted) {
				t.Fatalf("Read after SetDeadline(zero) = %v", err)
			}
			if _, err := c.Write([]byte("x")); !errors.Is(err, ErrInterrupted) {
				t.Fatalf("Write after Interrupt = %v", err)
			}
			if err := c.CloseWrite(); err != nil && kind == "socket" && !errors.Is(err, ErrInterrupted) {
				t.Fatalf("CloseWrite after Interrupt = %v", err)
			}
			if err := c.Close(); err != nil {
				t.Fatalf("Close after Interrupt = %v", err)
			}
		})
	}
}

// The far process of a socket handed over may have made the description
// blocking. Go's Close then waits for the read forever, and a deadline does
// nothing to it. Interrupt must still wake it, and Close must return.
func TestInterruptAndCloseWakeAReadOnABlockingDescription(t *testing.T) {
	for _, how := range []string{"Interrupt", "Close"} {
		t.Run(how, func(t *testing.T) {
			c, _ := owned(t)
			conntest.MakeBlocking(t, c.NetConn().(syscall.Conn))
			read := make(chan error, 1)
			go func() { _, err := c.Read(make([]byte, 1)); read <- err }()
			testwait.For(t, "the Read to block in a system call", func() bool {
				buf := make([]byte, 1<<16)
				stacks := string(buf[:runtimeStack(buf)])
				for _, g := range strings.Split(stacks, "\n\n") {
					head, _, _ := strings.Cut(g, "\n")
					if strings.Contains(head, "[syscall") && strings.Contains(g, "own.TestInterruptAndCloseWakeAReadOnABlockingDescription") {
						return true
					}
				}
				return false
			})
			closed := make(chan error, 1)
			go func() {
				if how == "Interrupt" {
					c.Interrupt()
					closed <- nil
					return
				}
				closed <- c.Close()
			}()
			if err, _ := testwait.Recv(t, read, "the Read to wake"); !errors.Is(err, ErrInterrupted) {
				t.Fatalf("Read = %v", err)
			}
			if err, _ := testwait.Recv(t, closed, how+" to return"); err != nil {
				t.Fatalf("%s = %v", how, err)
			}
			if how == "Interrupt" {
				// Close after the wake frees the descriptor without waiting.
				done := make(chan error, 1)
				go func() { done <- c.Close() }()
				if err, _ := testwait.Recv(t, done, "Close to return"); err != nil {
					t.Fatalf("Close = %v", err)
				}
			}
		})
	}
}

func TestStep(t *testing.T) {
	t.Run("a cancelled context interrupts and wins", func(t *testing.T) {
		c, _ := owned(t)
		ctx, cancel := context.WithCancel(context.Background())
		started := make(chan struct{})
		res := make(chan error, 1)
		go func() {
			res <- c.Step(ctx, 0, func() error {
				close(started)
				_, err := c.Read(make([]byte, 1))
				return err
			})
		}()
		testwait.Closed(t, started, "the step to start")
		cancel()
		if err, _ := testwait.Recv(t, res, "Step to return"); !errors.Is(err, context.Canceled) {
			t.Fatalf("Step = %v, want context.Canceled, not what the woken Read said", err)
		}
		testwait.Closed(t, c.Done(), "the connection to be interrupted")
	})
	t.Run("cancelled just as it worked", func(t *testing.T) {
		c, _ := owned(t)
		ctx, cancel := context.WithCancel(context.Background())
		err := c.Step(ctx, time.Minute, func() error {
			cancel() // the step succeeds, and the context ends before Step looks
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Step = %v, want context.Canceled: a step that ended as its context did has not been told it succeeded", err)
		}
		testwait.Closed(t, c.Done(), "the connection to be interrupted")
	})
	t.Run("a context that has ended runs nothing", func(t *testing.T) {
		c, _ := owned(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		ran := false
		if err := c.Step(ctx, 0, func() error { ran = true; return nil }); !errors.Is(err, context.Canceled) || ran {
			t.Fatalf("Step = %v, ran %v", err, ran)
		}
	})
	t.Run("the duration expiring is f's error, and interrupts: the protocol state is unknown", func(t *testing.T) {
		c, _ := owned(t)
		err := c.Step(context.Background(), 20*time.Millisecond, func() error { // testwait:ok the duration under test: the far end never answers
			_, err := c.Read(make([]byte, 1))
			return err
		})
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("Step = %v, want os.ErrDeadlineExceeded", err)
		}
		testwait.Closed(t, c.Done(), "a timed out Step to interrupt the connection")
		if err := c.Step(context.Background(), 0, func() error { t.Error("ran"); return nil }); !errors.Is(err, ErrInterrupted) {
			t.Fatalf("a Step after the timeout = %v, want ErrInterrupted", err)
		}
	})
	t.Run("a connection that takes no deadline is bounded by a timer", func(t *testing.T) {
		a, _ := conntest.SocketPair(t)
		c := Wrap(noDeadline{a})
		t.Cleanup(func() { _ = c.Close() })
		err := c.Step(context.Background(), 20*time.Millisecond, func() error { // testwait:ok the duration under test: the far end never answers
			_, err := c.Read(make([]byte, 1))
			return err
		})
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("Step = %v, want os.ErrDeadlineExceeded", err)
		}
		testwait.Closed(t, c.Done(), "a timed out Step to interrupt the connection")
	})
	t.Run("a Read right after a cancelled Step cannot succeed", func(t *testing.T) {
		c, far := owned(t)
		if _, err := far.Write([]byte("waiting")); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		err := c.Step(ctx, 0, func() error {
			cancel() // the context ends as f does
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Step = %v, want context.Canceled", err)
		}
		// No wait on Done: Step has interrupted by the time it returns, so
		// the bytes that are there are not handed out.
		if n, err := c.Read(make([]byte, 16)); n != 0 || !errors.Is(err, ErrInterrupted) {
			t.Fatalf("Read right after Step = %d, %v, want ErrInterrupted", n, err)
		}
		select {
		case <-c.Done():
		default:
			t.Fatal("Done was not closed when Step returned")
		}
	})
	t.Run("a timeout whose error lost its sentinel still interrupts", func(t *testing.T) {
		c, _ := owned(t)
		err := c.Step(context.Background(), 20*time.Millisecond, func() error { // testwait:ok the duration under test: the far end never answers
			_, err := c.Read(make([]byte, 1))
			return fmt.Errorf("reading the answer: %v", err) // %v: errors.Is cannot see through it
		})
		if err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("Step = %v, want f's flattened error", err)
		}
		select {
		case <-c.Done():
		default:
			t.Fatal("a Step that ran out of its duration left the connection usable")
		}
	})
	t.Run("the sooner of the duration and the context's deadline", func(t *testing.T) {
		c, _ := owned(t)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond) // testwait:ok the deadline under test
		defer cancel()
		err := c.Step(ctx, time.Hour, func() error {
			_, err := c.Read(make([]byte, 1))
			return err
		})
		// Only the context's timer can end this: its deadline is not on the socket.
		if err != context.DeadlineExceeded {
			t.Fatalf("Step = %v, want exactly context.DeadlineExceeded", err)
		}
		testwait.Closed(t, c.Done(), "the connection to be interrupted")
	})
	t.Run("success clears the deadline", func(t *testing.T) {
		c, far := owned(t)
		if err := c.Step(context.Background(), 20*time.Millisecond, func() error { return nil }); err != nil { // testwait:ok the duration under test
			t.Fatal(err)
		}
		assertNoDeadline(t, c, far)
	})
	t.Run("a failing f returns its error and clears the deadline", func(t *testing.T) {
		c, far := owned(t)
		boom := errors.New("boom")
		if err := c.Step(context.Background(), 20*time.Millisecond, func() error { return boom }); err != boom { // testwait:ok the duration under test
			t.Fatalf("Step = %v", err)
		}
		assertNoDeadline(t, c, far)
	})
	t.Run("two at once is refused", func(t *testing.T) {
		c, _ := owned(t)
		inside := make(chan struct{})
		release := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- c.Step(context.Background(), 0, func() error { close(inside); <-release; return nil })
		}()
		testwait.Closed(t, inside, "the first step to start")
		if err := c.Step(context.Background(), 0, func() error { return nil }); !errors.Is(err, ErrStepBusy) {
			t.Fatalf("a nested Step = %v, want ErrStepBusy", err)
		}
		close(release)
		testwait.Recv(t, done, "the first step to end")
		if err := c.Step(context.Background(), 0, func() error { return nil }); err != nil {
			t.Fatalf("a Step after the first ended = %v", err)
		}
	})
	t.Run("an interrupted connection runs nothing", func(t *testing.T) {
		c, _ := owned(t)
		c.Interrupt()
		if err := c.Step(context.Background(), 0, func() error { t.Error("ran"); return nil }); !errors.Is(err, ErrInterrupted) {
			t.Fatalf("Step = %v", err)
		}
	})
}

// assertNoDeadline shows that c has no deadline left: a Read that starts
// after the old 20 ms one has passed still waits, and gets what far sends.
func assertNoDeadline(t *testing.T, c *Conn, far net.Conn) {
	t.Helper()
	read := make(chan error, 1)
	go func() { _, err := c.Read(make([]byte, 1)); read <- err }()
	select {
	case err := <-read:
		t.Fatalf("Read returned early: %v", err)
	case <-time.After(60 * time.Millisecond): // testwait:ok showing that nothing happens: the old deadline was 20 ms
	}
	if _, err := far.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	if err, _ := testwait.Recv(t, read, "the Read"); err != nil {
		t.Fatalf("Read = %v", err)
	}
}

func TestUnread(t *testing.T) {
	c, far := owned(t)
	if _, err := far.Write([]byte("HEAD\r\nbody-bytes")); err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(c)
	line, err := br.ReadString('\n')
	if err != nil || line != "HEAD\r\n" {
		t.Fatalf("read %q, %v", line, err)
	}
	c.Unread(br)
	if c.Buffered() != len("body-bytes") {
		t.Fatalf("Buffered = %d", c.Buffered())
	}
	b := make([]byte, 4)
	n, _ := c.Read(b)
	if string(b[:n]) != "body" {
		t.Fatalf("read %q first, want the buffered bytes in order", b[:n])
	}
	rest, _ := io.ReadAll(io.LimitReader(c, int64(len("-bytes"))))
	if string(rest) != "-bytes" || c.Buffered() != 0 {
		t.Fatalf("read %q, buffered %d", rest, c.Buffered())
	}
	// A second Unread goes in front of what is still waiting.
	if _, err := far.Write([]byte("later")); err != nil {
		t.Fatal(err)
	}
	br = bufio.NewReader(c)
	if _, err := br.Peek(5); err != nil {
		t.Fatal(err)
	}
	c.Unread(br)
	if got := make([]byte, 5); func() bool { _, err := io.ReadFull(c, got); return err == nil && string(got) == "later" }() == false {
		t.Fatal("Unread bytes were lost")
	}
}

// Layer with bytes buffered by Unread hands build a view that returns them
// first, in order and before anything the socket delivers, and the layer is
// the connection's view afterwards. A peer that sent its first protocol
// bytes ahead of the layer's own handshake loses nothing.
func TestLayerSeesBufferedBytesFirst(t *testing.T) {
	c, far := owned(t)
	if _, err := far.Write([]byte("HEAD\r\nhello-bytes")); err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(c)
	if _, err := br.ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	c.Unread(br)
	if _, err := far.Write([]byte("+later")); err != nil {
		t.Fatal(err)
	}
	var seen net.Conn
	if err := c.Layer(func(under net.Conn) net.Conn { seen = under; return under }); err != nil {
		t.Fatalf("Layer with bytes buffered: %v", err)
	}
	if c.Buffered() != 0 {
		t.Fatalf("Buffered = %d after Layer took them", c.Buffered())
	}
	got := make([]byte, len("hello-bytes+later"))
	if _, err := io.ReadFull(seen, got); err != nil || string(got) != "hello-bytes+later" {
		t.Fatalf("the layer read %q, %v", got, err)
	}
	// Writes through the layer reach the far side.
	go func() { _, _ = seen.Write([]byte("pong")) }()
	pong := make([]byte, 4)
	if _, err := io.ReadFull(far, pong); err != nil || string(pong) != "pong" {
		t.Fatalf("far read %q, %v", pong, err)
	}
}

// Layer swaps the view and keeps one owner: Close closes the socket, and
// closing is not undone by a layer that would block in it.
// A layer built over buffered bytes still has the half close of the socket
// under it: Pipe passes a goodbye on with it, and an error would abort the pipe.
func TestHalfCloseThroughALayerOverBufferedBytes(t *testing.T) {
	c, far := owned(t)
	if _, err := far.Write([]byte("HEAD\r\nrest")); err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(c)
	if _, err := br.ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	c.Unread(br)
	if err := c.Layer(func(under net.Conn) net.Conn { return under }); err != nil {
		t.Fatal(err)
	}
	if err := c.CloseWrite(); err != nil {
		t.Fatalf("CloseWrite through the layer: %v", err)
	}
	_ = far.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends at the half close
	if b, err := io.ReadAll(far); err != nil || len(b) != 0 {
		t.Fatalf("far read %q, %v; want the half close", b, err)
	}
}

func TestLayerAndClose(t *testing.T) {
	c, far := owned(t)
	var layered atomic.Bool
	if err := c.Layer(func(under net.Conn) net.Conn { return &stuckClose{Conn: under, layered: &layered} }); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write([]byte("through the layer")); err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 17)
	if _, err := io.ReadFull(far, b); err != nil || !layered.Load() {
		t.Fatalf("the write did not go through the layer: %q, %v", b, err)
	}
	done := make(chan struct{})
	go func() { _ = c.Close(); close(done) }()
	testwait.Closed(t, done, "Close to return though the layer's Close would block")
	if !isClosed(t, far) {
		t.Fatal("the socket was not closed")
	}
}

type stuckClose struct {
	net.Conn
	layered *atomic.Bool
}

func (s *stuckClose) Write(p []byte) (int, error) { s.layered.Store(true); return s.Conn.Write(p) }
func (s *stuckClose) Close() error                { select {} }

func TestCloseWriteWithoutAHalfCloseIsUnsupported(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	c := Wrap(a)
	defer c.Close()
	if err := c.CloseWrite(); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("CloseWrite on net.Pipe = %v, want errors.ErrUnsupported", err)
	}
	// And it never closes the connection.
	go func() { _, _ = b.Write([]byte("x")) }()
	if _, err := c.Read(make([]byte, 1)); err != nil {
		t.Fatalf("the connection was closed by the failed CloseWrite: %v", err)
	}
}

func TestConcurrentInterruptAndClose(t *testing.T) {
	c, _ := owned(t)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(3)
		go func() { defer wg.Done(); c.Interrupt() }()
		go func() { defer wg.Done(); _ = c.Close() }()
		go func() { defer wg.Done(); _ = c.SetDeadline(time.Time{}); _, _ = c.Read(make([]byte, 1)) }()
	}
	wg.Wait()
}

func TestLease(t *testing.T) {
	var n int
	l := Hold(func() { n++ })
	l.Drop()
	l.Drop()
	if n != 1 {
		t.Fatalf("Drop ran f %d times, want once", n)
	}
	l = Hold(func() { n++ })
	move := l.Move()
	l.Drop()
	if n != 1 {
		t.Fatal("Drop after Move ran f")
	}
	move()
	move()
	if n != 2 {
		t.Fatalf("the moved release ran %d times in all, want once more", n)
	}
	// Moved into OnClose, it runs on Close, once.
	c, _ := owned(t)
	l = Hold(func() { n++ })
	c.OnClose(l.Move())
	l.Drop()
	_ = c.Close()
	_ = c.Close()
	if n != 3 {
		t.Fatalf("n = %d, want one release by Close", n)
	}
	var nilLease *Lease
	nilLease.Drop()
	nilLease.Move()()
	Hold(nil).Drop()
	Hold(nil).Move()()
}

func runtimeStack(buf []byte) int { return runtime.Stack(buf, true) }

func TestPipeOfAMovedHandlePanics(t *testing.T) {
	a, _ := owned(t)
	b, _ := owned(t)
	_ = a.Keep()
	defer func() {
		if recover() == nil {
			t.Fatal("Pipe of a moved handle ran")
		}
	}()
	Pipe(context.Background(), a, b)
}

// noDeadline is a connection that refuses deadlines but is a socket, so
// that Interrupt can still shut it down.
type noDeadline struct{ net.Conn }

var errNoDeadline = errors.New("no deadlines here")

func (noDeadline) SetDeadline(time.Time) error      { return errNoDeadline }
func (noDeadline) SetReadDeadline(time.Time) error  { return errNoDeadline }
func (noDeadline) SetWriteDeadline(time.Time) error { return errNoDeadline }

func (n noDeadline) SyscallConn() (syscall.RawConn, error) {
	return n.Conn.(syscall.Conn).SyscallConn()
}

// wrapper is a connection that wraps a socket and says so with NetConn, as
// tls.Conn does, without being a syscall.Conn itself.
type wrapper struct{ net.Conn }

func (w wrapper) NetConn() net.Conn { return w.Conn }

func TestInterruptReachesTheSocketUnderAWrapper(t *testing.T) {
	a, _ := conntest.SocketPair(t)
	conntest.MakeBlocking(t, a.(syscall.Conn)) // a deadline would not wake a read on this one
	c := Wrap(wrapper{a})
	t.Cleanup(func() { _ = c.Close() })
	read := conntest.BlockedRead(t, c)
	c.Interrupt()
	if err, _ := testwait.Recv(t, read, "the Read to end"); !errors.Is(err, ErrInterrupted) {
		t.Fatalf("Read = %v, want ErrInterrupted", err)
	}
}

// A Step whose function ends by seeing the context end reports the cancel
// every time, however the cancel and the end of the function interleave.
func TestStepReportsACancelThatEndedItsFunction(t *testing.T) {
	for i := 0; i < 50000; i++ {
		c, far := owned(t)
		ctx, cancel := context.WithCancel(context.Background())
		go cancel()
		err := c.Step(ctx, time.Minute, func() error { <-ctx.Done(); return nil })
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("iteration %d: Step = %v, want context.Canceled", i, err)
		}
		// Both ends go now: 50000 pairs held until the test ends would be more
		// descriptors than a macOS runner allows.
		_ = c.Close()
		_ = far.Close()
	}
}

// An interrupted TCP connection is aborted, not ended: once its owner closes
// it, the far side's read fails with a reset instead of reading a clean end
// (which a TLS peer would take for the goodbye).
func TestInterruptThenCloseResetsTheFarSideOfATCPConnection(t *testing.T) {
	a, far := tcpPair(t)
	c := Wrap(a)
	c.Interrupt()
	_ = c.Close()
	_ = far.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends with the reset
	if _, err := far.Read(make([]byte, 1)); !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("far Read = %v, want ECONNRESET", err)
	}
}

// A clean Close and CloseWrite stay graceful: what was written arrives, then
// the far side reads the end.
func TestCloseAndCloseWriteOfATCPConnectionAreGraceful(t *testing.T) {
	for name, end := range map[string]func(c *Conn){
		"CloseWrite then Close": func(c *Conn) { _ = c.CloseWrite(); _ = c.Close() },
		"Close":                 func(c *Conn) { _ = c.Close() },
	} {
		t.Run(name, func(t *testing.T) {
			a, far := tcpPair(t)
			c := Wrap(a)
			if _, err := c.Write([]byte("all of it")); err != nil {
				t.Fatal(err)
			}
			end(c)
			_ = far.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends with the close
			b, err := io.ReadAll(far)
			if err != nil || string(b) != "all of it" {
				t.Fatalf("far read %q, %v; want the data and a clean end", b, err)
			}
		})
	}
}

// What the abort is for: a TLS peer reads a close without close_notify at a
// record boundary as a clean end, so an interrupted connection has to be
// closed with a reset for the peer to see a failure.
func TestInterruptedTLSOverTCPFailsTheFarSideInsteadOfEndingIt(t *testing.T) {
	srvCfg, cliCfg := tlsConfigs(t)
	a, b := tcpPair(t)
	server := Wrap(a)
	if err := server.Layer(func(under net.Conn) net.Conn { return tls.Server(under, srvCfg) }); err != nil {
		t.Fatal(err)
	}
	client := tls.Client(b, cliCfg)
	defer client.Close()
	errc := make(chan error, 1)
	go func() { errc <- client.Handshake() }()
	go func() { _, _ = server.Write([]byte("hello")) }()
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 5)
	if _, err := io.ReadFull(client, buf); err != nil {
		t.Fatal(err)
	}
	server.Interrupt()
	_ = server.Close()
	_ = client.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends with the reset
	if _, err := client.Read(buf); err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("far Read = %v, want a failure that is not a clean end", err)
	}
}

// A Unix socket is not aborted: an interrupt ends it both ways at once, so the
// far side reads the end without waiting for the close, as before.
func TestInterruptOfAUnixSocketEndsItForTheFarSideAtOnce(t *testing.T) {
	c, far := owned(t)
	c.Interrupt()
	_ = far.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends with the interrupt
	if _, err := far.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("far Read = %v, want EOF at the interrupt", err)
	}
}
