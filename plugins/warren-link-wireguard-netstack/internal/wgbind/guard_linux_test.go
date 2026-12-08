//go:build linux

package wgbind

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"syscall"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
	"golang.org/x/sys/unix"
	"golang.zx2c4.com/wireguard/conn"
)

// attachTo runs the filter attach on a UDP socket.
func attachTo(t *testing.T, c *net.UDPConn) error {
	t.Helper()
	rc, err := c.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var aerr error
	if err := rc.Control(func(fd uintptr) { aerr = attachEmptyDatagramFilter(int(fd)) }); err != nil {
		t.Fatal(err)
	}
	return aerr
}

// queuedSizes reads l without blocking until nothing is queued and returns
// the datagram sizes. Loopback delivery completes inside the send, so EAGAIN
// means the rest was dropped, and a filter that drops too much fails the
// test instead of hanging it.
func queuedSizes(t *testing.T, l *net.UDPConn) []int {
	t.Helper()
	rc, err := l.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var got []int
	buf := make([]byte, 2048)
	var rerr error
	if err := rc.Control(func(fd uintptr) {
		for {
			n, _, err := unix.Recvfrom(int(fd), buf, unix.MSG_DONTWAIT)
			if err != nil {
				if err != unix.EAGAIN {
					rerr = err
				}
				return
			}
			got = append(got, n)
		}
	}); err != nil {
		t.Fatal(err)
	}
	if rerr != nil {
		t.Fatal(rerr)
	}
	return got
}

// requireHookKeepsData is a fail-fast probe: it opens a loopback socket
// through wireguard-go's own hook list the way its listen config does, sends
// an empty datagram and then a 1-byte one, and requires that exactly the
// 1-byte one is queued. A hook that is missing or a filter that drops
// everything fails the calling test at once, instead of after the safety net
// of a blocking read.
func requireHookKeepsData(t *testing.T) {
	t.Helper()
	lc := net.ListenConfig{Control: func(network, address string, c syscall.RawConn) error {
		for _, fn := range controlFns {
			if err := fn(network, address, c); err != nil {
				return err
			}
		}
		return nil
	}}
	pc, err := lc.ListenPacket(context.Background(), "udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	l := pc.(*net.UDPConn)
	c, err := net.DialUDP("udp4", nil, l.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, p := range [][]byte{{}, {7}} {
		if _, err := c.Write(p); err != nil {
			t.Fatal(err)
		}
	}
	if got := queuedSizes(t, l); !slices.Equal(got, []int{1}) {
		t.Fatalf("a socket opened through wireguard-go's hooks queued sizes %v, want [1]", got)
	}
}

// TestEmptyDatagramFilterProgram checks the claim the filter rests on: for a
// UDP socket the program sees the UDP header, so a payload of 1 byte (length
// 9) is accepted and an empty one (length 8) is dropped. A socket without the
// filter is the control.
func TestEmptyDatagramFilterProgram(t *testing.T) {
	for _, tc := range []struct {
		network string
		ip      net.IP
	}{
		{"udp4", net.IPv4(127, 0, 0, 1)},
		{"udp6", net.IPv6loopback},
	} {
		t.Run(tc.network, func(t *testing.T) {
			sizes := func(filtered bool) []int {
				l, err := net.ListenUDP(tc.network, &net.UDPAddr{IP: tc.ip})
				if err != nil {
					t.Skipf("cannot listen on %s: %v", tc.network, err)
				}
				defer l.Close()
				if filtered {
					if err := attachTo(t, l); err != nil {
						t.Fatal(err)
					}
				}
				c, err := net.DialUDP(tc.network, nil, l.LocalAddr().(*net.UDPAddr))
				if err != nil {
					t.Fatal(err)
				}
				defer c.Close()
				for _, p := range [][]byte{{}, {7}, make([]byte, 1200)} {
					if _, err := c.Write(p); err != nil {
						t.Fatal(err)
					}
				}
				return queuedSizes(t, l)
			}
			if got := sizes(false); !slices.Equal(got, []int{0, 1, 1200}) {
				t.Fatalf("without the filter: sizes %v, want [0 1 1200]", got)
			}
			if got := sizes(true); !slices.Equal(got, []int{1, 1200}) {
				t.Fatalf("with the filter: sizes %v, want [1 1200]", got)
			}
		})
	}
}

// TestOpenedSocketsDropEmpty pins the linkname hook on wireguard-go's
// controlFns: right after Open, with no window, each of the bind's sockets
// drops an empty datagram, so one read of the bind sees the 1-byte datagram
// sent after it first. Without the filter that read returns 0 packets and the
// 1-byte datagram is lost (UP-1). The read runs in a goroutine under testwait,
// so a filter that drops everything fails the test (after the safety net)
// rather than hanging it; a missing hook fails at once.
func TestOpenedSocketsDropEmpty(t *testing.T) {
	requireHookKeepsData(t)
	b := New()
	// The inner bind's own receive functions: wgbind's wrapper would read
	// again after a batch with nothing kept, and hang when the hook is gone.
	fns, port, err := b.StdNetBind.Open(0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() }) // also unblocks a stuck read
	for i, dst := range []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback} {
		if i >= len(fns) {
			break
		}
		network := "udp4"
		if i == 1 {
			network = "udp6"
		}
		c, err := net.DialUDP(network, nil, &net.UDPAddr{IP: dst, Port: int(port)})
		if err != nil {
			t.Fatalf("%s: %v", network, err)
		}
		defer c.Close()
		for _, p := range [][]byte{{}, {1, 'x'}} {
			if _, err := c.Write(p); err != nil {
				t.Fatal(err)
			}
		}
		bufs := make([][]byte, b.BatchSize())
		for j := range bufs {
			bufs[j] = make([]byte, 2048)
		}
		sizes := make([]int, len(bufs))
		eps := make([]conn.Endpoint, len(bufs))
		type result struct {
			n   int
			err error
		}
		res := make(chan result, 1)
		go func() {
			n, err := fns[i](bufs, sizes, eps)
			res <- result{n, err}
		}()
		r, ok := testwait.Recv(t, res, network+" read of the bind")
		if !ok {
			break
		}
		n, err := r.n, r.err
		if err != nil {
			t.Fatal(err)
		}
		if n != 1 || sizes[0] != 2 || bufs[0][0] != 1 {
			t.Fatalf("%s: read n=%d sizes[0]=%d: the socket did not drop the empty datagram", network, n, sizes[0])
		}
	}
}

// TestFilterAttachFailureFailsOpen makes the attach fail: Open must fail and
// leave the bind closed, never run unprotected.
func TestFilterAttachFailureFailsOpen(t *testing.T) {
	boom := errors.New("attach refused")
	t.Cleanup(func() { attachFilter = attachEmptyDatagramFilter })
	attachFilter = func(int) error { return boom }
	b := New()
	fns, _, err := b.Open(0)
	attachFilter = attachEmptyDatagramFilter
	if err == nil {
		b.Close()
		t.Fatal("Open succeeded although the filter could not be attached")
	}
	if !errors.Is(err, boom) {
		t.Fatalf("error %v does not carry the attach error", err)
	}
	if fns != nil {
		t.Fatal("Open returned receive functions with its error")
	}
	// The failed Open left nothing open: opening again works.
	if _, _, err := b.Open(0); err != nil {
		t.Fatalf("Open after a failed Open: %v", err)
	}
	b.Close()
}

// reproBare is the UP-1 repro against a bare conn.StdNetBind: an empty
// datagram followed by 1, 2, 3 and 4, all queued before the first read, and
// the first byte of every non-empty datagram read, in order, up to 4. With
// filter false the wgbind hook is switched off for the open.
//
// It is deterministic with no sleep: a write to a loopback UDP socket queues
// the datagram before it returns, so all five are in the queue when the
// first read starts, and the read sees one batch of whatever the bind takes
// at a time. The last datagram is 4, so once 4 is read nothing sent can
// still arrive.
func reproBare(t *testing.T, filter bool) []byte {
	t.Helper()
	filterOff.Store(!filter)
	defer filterOff.Store(false)
	b := conn.NewStdNetBind()
	fns, port, err := b.Open(0)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	c, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: int(port)})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, p := range [][]byte{{}, {1, 'a'}, {2, 'b'}, {3, 'c'}, {4, 'z'}} {
		if _, err := c.Write(p); err != nil {
			t.Fatal(err)
		}
	}
	bufs := make([][]byte, b.BatchSize())
	for i := range bufs {
		bufs[i] = make([]byte, 2048)
	}
	sizes := make([]int, len(bufs))
	eps := make([]conn.Endpoint, len(bufs))
	firsts := make(chan byte, 8)
	go func() {
		defer close(firsts)
		for {
			n, err := fns[0](bufs, sizes, eps) // fns[0] is the IPv4 socket
			if err != nil {
				return
			}
			for i := 0; i < n; i++ {
				if sizes[i] > 0 {
					firsts <- bufs[i][0]
				}
			}
		}
	}()
	var got []byte
	for {
		f, ok := testwait.Recv(t, firsts, "the datagram starting with 4")
		if !ok {
			break
		}
		got = append(got, f)
		if f == 4 {
			break
		}
	}
	b.Close() // stops the reader
	for range firsts {
	}
	return got
}

// rxOffloadExpected reports whether this kernel is new enough (5.12) for
// wireguard-go to turn UDP_GRO on, so the bug must be reproducible.
func rxOffloadExpected(t *testing.T) bool {
	t.Helper()
	var u unix.Utsname
	if err := unix.Uname(&u); err != nil {
		t.Fatal(err)
	}
	var major, minor int
	if _, err := fmt.Sscanf(unix.ByteSliceToString(u.Release[:]), "%d.%d", &major, &minor); err != nil {
		t.Fatalf("kernel release %q: %v", unix.ByteSliceToString(u.Release[:]), err)
	}
	return major > 5 || major == 5 && minor >= 12
}

// TestZeroLengthDatagramRepro shows UP-1 and its workaround on the bare
// inner bind: with the filter 1 2 3 4 all arrive in order, whatever the
// batching. Without it, the datagram after the empty one is lost, which pins
// the upstream bug: if that half fails, wireguard-go may have fixed UP-1 and
// the workaround can go. The unfiltered half needs UDP_GRO, which a kernel
// of 5.12 or later must have.
func TestZeroLengthDatagramRepro(t *testing.T) {
	requireHookKeepsData(t)
	if got := reproBare(t, true); !slices.Equal(got, []byte{1, 2, 3, 4}) {
		t.Errorf("with the filter: first bytes %v, want [1 2 3 4]", got)
	}
	got := reproBare(t, false)
	if slices.Equal(got, []byte{1, 2, 3, 4}) {
		if rxOffloadExpected(t) {
			t.Errorf("without the filter all of 1 2 3 4 arrived: upstream may have fixed UP-1 (or UDP_GRO is off on this kernel, which is unexpected from 5.12); re-check before dropping the workaround")
		} else {
			t.Skip("kernel older than 5.12: no UDP_GRO, so the bug does not apply")
		}
		return
	}
	if !slices.Equal(got, []byte{2, 3, 4}) {
		t.Errorf("without the filter: first bytes %v, want [2 3 4] (datagram 1 lost); upstream may have changed UP-1", got)
	}
}

// TestFilterAttachFailureOnSecondSocket fails the attach only on the second
// socket (IPv6, which wireguard-go opens after IPv4): Open must still fail,
// leave the bind reusable (the next Open succeeds).
func TestFilterAttachFailureOnSecondSocket(t *testing.T) {
	boom := errors.New("attach refused on the second socket")
	t.Cleanup(func() { attachFilter = attachEmptyDatagramFilter })
	calls := 0
	attachFilter = func(fd int) error {
		calls++
		if calls == 2 {
			return boom
		}
		return attachEmptyDatagramFilter(fd)
	}
	b := New()
	fns, _, err := b.Open(0)
	if err == nil {
		b.Close()
		if calls == 1 {
			t.Skip("no IPv6 socket on this host, so there is no second socket")
		}
		t.Fatalf("Open succeeded with %d attach calls, want a failure on the second", calls)
	}
	if !errors.Is(err, boom) || fns != nil {
		t.Fatalf("Open returned %v (fns %v), want the attach error and no receive functions", err, fns)
	}
	attachFilter = attachEmptyDatagramFilter
	if _, _, err := b.Open(0); err != nil {
		t.Fatalf("Open after a failed Open: %v", err)
	}
	b.Close()
}
