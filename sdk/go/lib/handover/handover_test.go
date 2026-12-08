//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package handover

import (
	"bufio"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testfd"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// unixPair is a connected pair of unix stream connections.
func unixPair(t testing.TB) (a, b *net.UnixConn) {
	t.Helper()
	dir, err := os.MkdirTemp("", "ho")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	ln, err := net.Listen("unix", filepath.Join(dir, "s"))
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	ac, err := net.Dial("unix", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	bc, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ac.Close(); bc.Close() })
	return ac.(*net.UnixConn), bc.(*net.UnixConn)
}

// tcpPair is a connected pair of TCP connections on loopback.
func tcpPair(t testing.TB) (a, b net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	a, err = net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	b, err = ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close(); b.Close() })
	return a, b
}

// sendRaw writes msg on u with the sockets of every c attached.
func sendRaw(t *testing.T, u *net.UnixConn, msg string, cs ...syscall.Conn) {
	t.Helper()
	var fds []int
	for _, c := range cs {
		rc, err := c.SyscallConn()
		if err != nil {
			t.Fatal(err)
		}
		if err := rc.Control(func(fd uintptr) { fds = append(fds, int(fd)) }); err != nil {
			t.Fatal(err)
		}
	}
	// The descriptors stay valid for the write: the callers hold the conns.
	if _, _, err := u.WriteMsgUnix([]byte(msg), syscall.UnixRights(fds...), nil); err != nil {
		t.Fatal(err)
	}
}

// The whole exchange over real TCP: ask, the byte with the socket, the
// acknowledgement. The sender's copy stays usable until it has read the
// acknowledgement.
func TestExchange(t *testing.T) {
	plugin, warren := unixPair(t)
	mine, far := tcpPair(t)
	if !Possible(plugin, mine) {
		t.Fatal("a TCP connection over a unix connection is not possible")
	}
	sent := make(chan error, 1)
	go func() {
		if err := ReadAsk(plugin); err != nil {
			sent <- err
			return
		}
		if err := Send(plugin, mine); err != nil {
			sent <- err
			return
		}
		sent <- ReadAck(plugin)
	}()
	if err := WriteAsk(warren); err != nil {
		t.Fatal(err)
	}
	got, err := Receive(warren, time.Now().Add(testwait.Timeout())) // testwait:ok the receive's own deadline, as a safety net
	if err != nil {
		t.Fatal(err)
	}
	defer got.Close()
	if err := WriteAck(warren); err != nil {
		t.Fatal(err)
	}
	if err, _ := testwait.Recv(t, sent, "the sender to finish"); err != nil {
		t.Fatal(err)
	}
	mine.Close() // the sender's copy, closed after the acknowledgement
	if _, ok := socketOf(got); !ok {
		t.Fatalf("received a %T, want a TCP socket", got)
	}
	if _, err := got.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 4)
	_ = far.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on the read, the bytes are written
	if _, err := io.ReadFull(far, b); err != nil || string(b) != "ping" {
		t.Fatalf("far end read %q %v", b, err)
	}
}

func TestNotPossibleWithoutSockets(t *testing.T) {
	p1, p2 := net.Pipe()
	defer p1.Close()
	defer p2.Close()
	from, _ := unixPair(t)
	if Possible(from, p1) {
		t.Fatal("a pipe is not a socket to hand over")
	}
	if Possible(p1, from) {
		t.Fatal("a pipe cannot carry a socket")
	}
	if err := Send(from, p1); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("Send of a pipe: %v, want ErrUnsupported", err)
	}
	if _, err := Receive(p1, time.Time{}); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("Receive on a pipe: %v, want ErrUnsupported", err)
	}
}

func TestAskAndAckAreChecked(t *testing.T) {
	r := func(s string) io.Reader { return bufio.NewReader(stringReader(s)) }
	if err := ReadAsk(r("A")); err != nil {
		t.Fatal(err)
	}
	if err := ReadAck(r("K")); err != nil {
		t.Fatal(err)
	}
	if err := ReadAsk(r("K")); err == nil {
		t.Fatal("an acknowledgement passed for an ask")
	}
	if err := ReadAck(r("")); !errors.Is(err, io.EOF) {
		t.Fatalf("ReadAck at the end of the stream: %v, want io.EOF", err)
	}
}

type stringReader string

func (s stringReader) Read(p []byte) (int, error) {
	if len(s) == 0 {
		return 0, io.EOF
	}
	return copy(p, s), nil
}

// A descriptor attached to bytes that a read through Guard consumes is
// closed, not leaked into this process: by the kernel on Linux, by the guard
// on macOS and the BSDs. Everything but Receive reads this way, so a plugin
// cannot plant a descriptor anywhere else.
func TestPlainReadDiscardsADescriptor(t *testing.T) {
	plugin, raw := unixPair(t)
	warren := Guard(raw)
	mine, _ := tcpPair(t)
	before := testfd.Snapshot(t)
	for i, read := range []func() error{
		func() error { _, err := warren.Read(make([]byte, 8)); return err },
		func() error { _, err := bufio.NewReader(warren).ReadString('\n'); return err },
		func() error { _, err := io.ReadFull(warren, make([]byte, 5)); return err },
	} {
		sendRaw(t, plugin, "text\n", mine.(*net.TCPConn))
		if err := read(); err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
		testfd.NoneAdded(t, before)
	}
}

// A byte that carries two descriptors is refused, and both are closed.
func TestReceiveRefusesTwoDescriptors(t *testing.T) {
	plugin, warren := unixPair(t)
	a, _ := tcpPair(t)
	b, _ := tcpPair(t)
	before := testfd.Snapshot(t)
	sendRaw(t, plugin, "S", a.(*net.TCPConn), b.(*net.TCPConn))
	if c, err := Receive(warren, time.Now().Add(testwait.Timeout())); err == nil { // testwait:ok the receive's own deadline, as a safety net
		c.Close()
		t.Fatal("took a socket from a byte that carried two")
	}
	testfd.NoneAdded(t, before)
}

// However many descriptors a byte carries, Receive closes all of them. The
// kernel installs every one it delivers on some systems even when the
// receiver's buffer holds one (macOS), which is what leaks them.
func TestReceiveClosesEveryDescriptorOfAManyDescriptorMessage(t *testing.T) {
	for _, count := range []int{2, 3, 16, 100, 200} {
		t.Run(strconv.Itoa(count), func(t *testing.T) {
			plugin, warren := unixPair(t)
			var files []syscall.Conn
			for range count {
				f, err := os.Open(os.DevNull)
				if err != nil {
					t.Fatal(err)
				}
				defer f.Close()
				files = append(files, f)
			}
			before := testfd.Snapshot(t)
			sendRaw(t, plugin, "S", files...)
			if c, err := Receive(warren, time.Now().Add(testwait.Timeout())); err == nil { // testwait:ok the receive's own deadline, as a safety net
				c.Close()
				t.Fatal("took a socket from a byte that carried many")
			}
			testfd.NoneAdded(t, before)
		})
	}
}

// A descriptor is close-on-exec by the time recvmsg returns, so a process
// started meanwhile does not inherit it (MSG_CMSG_CLOEXEC where there is one,
// the fork lock and CloseOnExec where there is not).
func TestRecvmsgReturnsCloseOnExecDescriptors(t *testing.T) {
	plugin, warren := unixPair(t)
	mine, _ := tcpPair(t)
	sendRaw(t, plugin, "S", mine.(*net.TCPConn))
	rc, err := warren.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var fds []int
	if err := rc.Read(func(fd uintptr) bool {
		var b [1]byte
		oob := make([]byte, oobSize)
		_, oobn, _, err := recvmsg(int(fd), b[:], oob)
		if err == syscall.EAGAIN {
			return false
		}
		if err != nil {
			t.Error(err)
		}
		fds = scanRights(oob[:oobn])
		return true
	}); err != nil {
		t.Fatal(err)
	}
	defer closeAll(fds)
	if len(fds) != 1 {
		t.Fatalf("%d descriptors, want 1", len(fds))
	}
	flags, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(fds[0]), syscall.F_GETFD, 0)
	if errno != 0 || flags&syscall.FD_CLOEXEC == 0 {
		t.Fatalf("the received descriptor is not close-on-exec: flags %d, %v", flags, errno)
	}
}

// Anything but one connected TCP socket on the right byte is refused.
func TestReceiveRefuses(t *testing.T) {
	tcp, _ := tcpPair(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	peer, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	udp, err := net.Dial("udp", peer.LocalAddr().String()) // connected, so only its type refuses it
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()
	pairA, _ := unixPair(t) // one end of a unix socketpair, the other could send descriptors
	cases := []struct {
		name string
		send func(t *testing.T, u *net.UnixConn)
	}{
		{"a unix socket", func(t *testing.T, u *net.UnixConn) { sendRaw(t, u, "S", pairA) }},
		{"a listener", func(t *testing.T, u *net.UnixConn) { sendRaw(t, u, "S", ln.(*net.TCPListener)) }},
		{"a connected datagram socket", func(t *testing.T, u *net.UnixConn) { sendRaw(t, u, "S", udp.(*net.UDPConn)) }},
		{"no descriptor", func(t *testing.T, u *net.UnixConn) { sendRaw(t, u, "S") }},
		{"the wrong byte", func(t *testing.T, u *net.UnixConn) { sendRaw(t, u, "x", tcp.(*net.TCPConn)) }},
		{"a plain byte first", func(t *testing.T, u *net.UnixConn) {
			sendRaw(t, u, "S")
			sendRaw(t, u, "S", tcp.(*net.TCPConn))
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plugin, warren := unixPair(t)
			before := testfd.Snapshot(t)
			tc.send(t, plugin)
			if c, err := Receive(warren, time.Now().Add(testwait.Timeout())); err == nil { // testwait:ok the receive's own deadline, as a safety net
				c.Close()
				t.Fatal("took the socket")
			}
			testfd.NoneAdded(t, before)
		})
	}
}

// Receive waits at most until its deadline, and the connection stays
// usable for the plain reads that follow.
func TestReceiveHonoursItsDeadline(t *testing.T) {
	plugin, warren := unixPair(t)
	before := testfd.Snapshot(t)
	start := time.Now()
	_, err := Receive(warren, start.Add(50*time.Millisecond)) // testwait:ok the deadline under test, nothing is sent
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("Receive: %v, want a deadline error", err)
	}
	if d := time.Since(start); d > testwait.Timeout() {
		t.Fatalf("Receive took %v", d)
	}
	testfd.NoneAdded(t, before)
	// A real exchange in both directions, under a deadline of its own so a
	// connection left with the expired one fails here and does not hang.
	for _, c := range []*net.UnixConn{plugin, warren} {
		if err := c.SetDeadline(time.Now().Add(testwait.Timeout())); err != nil { // testwait:ok a safety net for the exchange
			t.Fatal(err)
		}
	}
	if _, err := plugin.Write([]byte("x")); err != nil {
		t.Fatalf("write after the deadline: %v", err)
	}
	var b [1]byte
	if _, err := io.ReadFull(warren, b[:]); err != nil || b[0] != 'x' {
		t.Fatalf("read after the deadline: %q, %v", b[:], err)
	}
	if _, err := warren.Write([]byte("y")); err != nil {
		t.Fatalf("write after the deadline: %v", err)
	}
	if _, err := io.ReadFull(plugin, b[:]); err != nil || b[0] != 'y' {
		t.Fatalf("read back: %q, %v", b[:], err)
	}
}

// Receive ends when the connection does.
func TestReceiveEndsWithTheConnection(t *testing.T) {
	plugin, warren := unixPair(t)
	plugin.Close()
	if c, err := Receive(warren, time.Now().Add(testwait.Timeout())); err == nil { // testwait:ok the receive's own deadline, as a safety net
		c.Close()
		t.Fatal("took a socket from a closed connection")
	}
}

// handedOver hands a TCP socket over and returns Warren's end, the far end, and
// the plugin making the shared file description blocking.
func handedOver(t testing.TB) (got, far net.Conn, block func()) {
	t.Helper()
	got, far, set := handedOverFlag(t)
	return got, far, func() { set(true) }
}

// handedOverFlag is handedOver with the plugin's hand on the flag: set(true)
// makes the shared file description blocking, set(false) non-blocking again.
func handedOverFlag(t testing.TB) (got, far net.Conn, set func(blocking bool)) {
	t.Helper()
	plugin, warren := unixPair(t)
	mine, far := tcpPair(t)
	sent := make(chan error, 1)
	go func() {
		if err := ReadAsk(plugin); err != nil {
			sent <- err
			return
		}
		if err := Send(plugin, mine); err != nil {
			sent <- err
			return
		}
		sent <- ReadAck(plugin)
	}()
	if err := WriteAsk(warren); err != nil {
		t.Fatal(err)
	}
	got, err := Receive(warren, time.Now().Add(testwait.Timeout())) // testwait:ok the receive's own deadline, as a safety net
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { got.Close() })
	if err := WriteAck(warren); err != nil {
		t.Fatal(err)
	}
	if err, _ := testwait.Recv(t, sent, "the sender to finish"); err != nil {
		t.Fatal(err)
	}
	return got, far, func(blocking bool) {
		rc, err := mine.(*net.TCPConn).SyscallConn()
		if err != nil {
			t.Fatal(err)
		}
		if err := rc.Control(func(fd uintptr) {
			if err := syscall.SetNonblock(int(fd), !blocking); err != nil {
				t.Error(err)
			}
		}); err != nil {
			t.Fatal(err)
		}
	}
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// A plugin that makes the socket blocking cannot keep a deadline from ending
// a read or a write that is in flight.
func TestDeadlineEndsOperationsOnABlockingSocket(t *testing.T) {
	t.Run("read", func(t *testing.T) {
		got, _, block := handedOver(t)
		block()
		_ = got.SetReadDeadline(time.Now().Add(100 * time.Millisecond)) // testwait:ok the deadline under test
		res := make(chan error, 1)
		go func() { _, err := got.Read(make([]byte, 1)); res <- err }()
		if err, _ := testwait.Recv(t, res, "the read to end at its deadline"); !isTimeout(err) {
			t.Fatalf("read: %v, want a timeout", err)
		}
	})
	t.Run("write", func(t *testing.T) {
		got, _, block := handedOver(t)
		block()
		_ = got.SetWriteDeadline(time.Now().Add(100 * time.Millisecond)) // testwait:ok the deadline under test
		res := make(chan error, 1)
		go func() {
			buf := make([]byte, 1<<16)
			for { // the far end reads nothing: the buffers fill and a write blocks
				if _, err := got.Write(buf); err != nil {
					res <- err
					return
				}
			}
		}()
		if err, _ := testwait.Recv(t, res, "the write to end at its deadline"); !isTimeout(err) {
			t.Fatalf("write: %v, want a timeout", err)
		}
	})
	t.Run("close", func(t *testing.T) {
		got, _, block := handedOver(t)
		block()
		res := make(chan error, 1)
		go func() { _, err := got.Read(make([]byte, 1)); res <- err }()
		time.Sleep(50 * time.Millisecond) // testwait:ok the read must be blocked before the close
		_ = got.Close()
		if err, _ := testwait.Recv(t, res, "the read to end at the close"); err == nil {
			t.Fatal("read returned no error")
		}
	})
}

// On an ordinary socket a deadline that passes, in flight or idle, only
// fails the operation: the connection carries on.
func TestPassedDeadlineLeavesAnOrdinarySocketUsable(t *testing.T) {
	got, far, _ := handedOver(t)
	// In flight: the read waits, the deadline passes, the poller ends it.
	_ = got.SetReadDeadline(time.Now().Add(50 * time.Millisecond)) // testwait:ok the deadline under test
	if _, err := got.Read(make([]byte, 1)); !isTimeout(err) {
		t.Fatalf("read in flight: %v, want a timeout", err)
	}
	// Idle: the deadline passes with nothing waiting.
	_ = got.SetReadDeadline(time.Now().Add(20 * time.Millisecond)) // testwait:ok the deadline under test
	time.Sleep(50 * time.Millisecond)                              // testwait:ok the deadline must pass with no operation in flight
	if _, err := got.Read(make([]byte, 1)); !isTimeout(err) {
		t.Fatalf("read after an idle deadline: %v, want a timeout", err)
	}
	_ = got.SetDeadline(time.Time{})
	if _, err := far.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 1)
	_ = got.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read whose byte is written
	if _, err := io.ReadFull(got, b); err != nil || b[0] != 'x' {
		t.Fatalf("read after the deadlines: %q, %v", b, err)
	}
	if _, err := got.Write([]byte("y")); err != nil {
		t.Fatalf("write after the deadlines: %v", err)
	}
}

// shutdown ends the channel with a FIN, except on a socket that was aborted
// (SO_LINGER on with a time of zero): that one is reset by the last close.
// A socket lingering for some time is not aborted.
func TestShutdownSkipsOnlyASocketThatWasAborted(t *testing.T) {
	for _, tc := range []struct {
		linger  int
		wantFIN bool
	}{{-1, true}, {5, true}, {0, false}} {
		a, far := tcpPair(t)
		if tc.linger >= 0 {
			if err := a.(*net.TCPConn).SetLinger(tc.linger); err != nil {
				t.Fatal(err)
			}
		}
		shutdown(a)
		_ = far.SetReadDeadline(time.Now().Add(100 * time.Millisecond)) // testwait:ok the absence of a FIN is what is asserted
		_, err := far.Read(make([]byte, 1))
		if gotFIN := err == io.EOF; gotFIN != tc.wantFIN {
			t.Fatalf("linger %d: far Read = %v, want a FIN: %v", tc.linger, err, tc.wantFIN)
		}
	}
}
