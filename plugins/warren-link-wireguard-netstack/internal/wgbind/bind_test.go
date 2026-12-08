package wgbind

import (
	"net"
	"net/netip"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
	"golang.zx2c4.com/wireguard/conn"
)

const testKey = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"

// listener is a plain UDP socket standing in for a peer's candidate address.
type listener struct {
	c *net.UDPConn
}

func listen(t *testing.T, network string, ip net.IP) *listener {
	t.Helper()
	c, err := net.ListenUDP(network, &net.UDPAddr{IP: ip})
	if err != nil {
		t.Skipf("cannot listen on %s %v: %v", network, ip, err)
	}
	t.Cleanup(func() { c.Close() })
	return &listener{c}
}

func (l *listener) addr() netip.AddrPort { return l.c.LocalAddr().(*net.UDPAddr).AddrPort() }

// read returns the next datagram and the port it came from, bounded by the
// test timeout.
func (l *listener) read(t *testing.T) (string, uint16) {
	t.Helper()
	l.c.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok safety-net bound on a blocking read
	buf := make([]byte, 2048)
	n, from, err := l.c.ReadFromUDPAddrPort(buf)
	if err != nil {
		t.Fatalf("read on %s: %v", l.addr(), err)
	}
	return string(buf[:n]), from.Port()
}

// openBind opens a bind on a port the system picks and returns it with that
// port.
func openBind(t *testing.T) (*Bind, uint16) {
	t.Helper()
	b := New()
	_, port, err := b.Open(0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	return b, port
}

func setEndpoint(t *testing.T, b *Bind, key string) conn.Endpoint {
	t.Helper()
	ep, err := b.ParseEndpoint(SetPrefix + key)
	if err != nil {
		t.Fatal(err)
	}
	return ep
}

func TestParseEndpoint(t *testing.T) {
	b := New()
	ep, err := b.ParseEndpoint("set:" + testKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := ep.(*SetEndpoint); !ok || ep.DstToString() != "set:"+testKey {
		t.Fatalf("%T %q", ep, ep.DstToString())
	}
	// Upper case names the same set.
	up, err := b.ParseEndpoint("set:" + strings.ToUpper(testKey))
	if err != nil || up.DstToString() != "set:"+testKey {
		t.Fatalf("%v %v", up, err)
	}
	// Anything else is the inner bind's.
	plain, err := b.ParseEndpoint("192.0.2.7:51820")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := plain.(*conn.StdNetEndpoint); !ok || plain.DstToString() != "192.0.2.7:51820" {
		t.Fatalf("%T %q", plain, plain.DstToString())
	}
	if _, err := b.ParseEndpoint("set:nothex"); err == nil {
		t.Fatal("bad set name accepted")
	}
	if _, err := b.ParseEndpoint("not an address"); err == nil {
		t.Fatal("bad address accepted")
	}
}

func TestSetEndpointAddressesFollowTheSet(t *testing.T) {
	b := New()
	ep := setEndpoint(t, b, testKey)
	if ep.DstIP().IsValid() || ep.DstToBytes() != nil {
		t.Fatal("empty set has an address")
	}
	b.SetCandidates(testKey, []netip.AddrPort{ap("192.0.2.1:5"), ap("192.0.2.2:6")}, []netip.AddrPort{ap("192.0.2.2:6")})
	if ep.DstIP() != netip.MustParseAddr("192.0.2.1") {
		t.Fatalf("DstIP %v", ep.DstIP())
	}
	want, _ := ap("192.0.2.1:5").MarshalBinary()
	if !slices.Equal(ep.DstToBytes(), want) {
		t.Fatalf("DstToBytes %x", ep.DstToBytes())
	}
	b.UseQuiet(testKey, true)
	if ep.DstIP() != netip.MustParseAddr("192.0.2.2") {
		t.Fatalf("after the quiet switch DstIP %v", ep.DstIP())
	}
	if ep.SrcIP().IsValid() || ep.SrcToString() != "" {
		t.Fatal("a set has no source")
	}
	ep.ClearSrc()
}

// TestSendReachesEveryCandidate is the proof the PR #11 audit found missing:
// one send to a set arrives at every address of the set, IPv4 and IPv6, and
// from the bind's one port.
func TestSendReachesEveryCandidate(t *testing.T) {
	b, port := openBind(t)
	ls := []*listener{
		listen(t, "udp4", net.IPv4(127, 0, 0, 1)),
		listen(t, "udp4", net.IPv4(127, 0, 0, 1)),
		listen(t, "udp4", net.IPv4(127, 0, 0, 1)),
		listen(t, "udp6", net.IPv6loopback),
	}
	var full []netip.AddrPort
	for _, l := range ls {
		full = append(full, l.addr())
	}
	b.SetCandidates(testKey, full, full[:1])
	if err := b.Send([][]byte{[]byte("\x01hello")}, setEndpoint(t, b, testKey)); err != nil {
		t.Fatal(err)
	}
	for i, l := range ls {
		got, from := l.read(t)
		if got != "\x01hello" {
			t.Errorf("candidate %d got %q", i, got)
		}
		if from != port {
			t.Errorf("candidate %d saw port %d, want the bind's %d", i, from, port)
		}
	}
}

func TestSendBatchReachesEveryCandidate(t *testing.T) {
	b, _ := openBind(t)
	l1 := listen(t, "udp4", net.IPv4(127, 0, 0, 1))
	l2 := listen(t, "udp4", net.IPv4(127, 0, 0, 1))
	b.SetCandidates(testKey, []netip.AddrPort{l1.addr(), l2.addr()}, nil)
	if err := b.Send([][]byte{[]byte("\x04one"), []byte("\x04two")}, setEndpoint(t, b, testKey)); err != nil {
		t.Fatal(err)
	}
	for _, l := range []*listener{l1, l2} {
		for _, want := range []string{"\x04one", "\x04two"} {
			if got, _ := l.read(t); got != want {
				t.Errorf("got %q, want %q", got, want)
			}
		}
	}
}

func TestQuietSwitchLimitsTheFanOut(t *testing.T) {
	b, _ := openBind(t)
	ls := []*listener{
		listen(t, "udp4", net.IPv4(127, 0, 0, 1)),
		listen(t, "udp4", net.IPv4(127, 0, 0, 1)),
		listen(t, "udp4", net.IPv4(127, 0, 0, 1)),
	}
	full := []netip.AddrPort{ls[0].addr(), ls[1].addr(), ls[2].addr()}
	b.SetCandidates(testKey, full, full[:1])
	ep := setEndpoint(t, b, testKey)

	b.UseQuiet(testKey, true)
	if got := b.Candidates(testKey); !slices.Equal(got, full[:1]) {
		t.Fatalf("Candidates %v", got)
	}
	if err := b.Send([][]byte{[]byte("\x01quiet")}, ep); err != nil {
		t.Fatal(err)
	}
	b.UseQuiet(testKey, false)
	if err := b.Send([][]byte{[]byte("\x01full")}, ep); err != nil {
		t.Fatal(err)
	}
	// Datagrams from one socket arrive in order on loopback, so a listener
	// outside the quiet set sees "full" first exactly when "quiet" skipped it.
	if got, _ := ls[0].read(t); got != "\x01quiet" {
		t.Errorf("quiet candidate first got %q", got)
	}
	if got, _ := ls[0].read(t); got != "\x01full" {
		t.Errorf("quiet candidate second got %q", got)
	}
	for _, l := range ls[1:] {
		if got, _ := l.read(t); got != "\x01full" {
			t.Errorf("non-quiet candidate got %q first", got)
		}
	}
}

func TestSendToEmptyOrUnknownSet(t *testing.T) {
	b, _ := openBind(t)
	if err := b.Send([][]byte{[]byte("\x01x")}, setEndpoint(t, b, testKey)); err == nil {
		t.Fatal("send to an unknown set succeeded")
	}
	b.SetCandidates(testKey, nil, nil)
	if err := b.Send([][]byte{[]byte("\x01x")}, setEndpoint(t, b, testKey)); err == nil {
		t.Fatal("send to an empty set succeeded")
	}
}

func TestSendToOrdinaryEndpoint(t *testing.T) {
	b, port := openBind(t)
	l := listen(t, "udp4", net.IPv4(127, 0, 0, 1))
	ep, err := b.ParseEndpoint(l.addr().String())
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Send([][]byte{[]byte("\x01plain")}, ep); err != nil {
		t.Fatal(err)
	}
	if got, from := l.read(t); got != "\x01plain" || from != port {
		t.Fatalf("got %q from %d", got, from)
	}
}

// TestSendSucceedsWithOneWorkingCandidate has an unreachable candidate beside
// a good one. Whether the kernel refuses the send or not, the good one gets
// it; the all-fail case is TestFanOut's.
func TestSendSucceedsWithOneWorkingCandidate(t *testing.T) {
	b, _ := openBind(t)
	l := listen(t, "udp4", net.IPv4(127, 0, 0, 1))
	bad := ap("[fe80::1]:9")
	b.SetCandidates(testKey, []netip.AddrPort{bad, l.addr()}, nil)
	if err := b.Send([][]byte{[]byte("\x01ok")}, setEndpoint(t, b, testKey)); err != nil {
		t.Fatal(err)
	}
	if got, _ := l.read(t); got != "\x01ok" {
		t.Fatalf("got %q", got)
	}
}

type received struct {
	first byte
	from  netip.AddrPort
}

// TestReceiveFilter sends datagrams with every kind of first byte to the
// bind's port and expects only WireGuard's types through, in order and read
// as the device reads them, with the others counted. Zero-length datagrams
// are among them, with one directly before a WireGuard-type packet at an
// even position, so a missing kernel filter loses a packet the ordering check
// sees: on Linux the kernel filter drops them before the inner bind reads
// (UP-1), elsewhere the first byte filter does, so they are counted there
// only.
func TestReceiveFilter(t *testing.T) {
	requireHookKeepsData(t)
	b := New()
	fns, port, err := b.Open(0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	got := make(chan received, 16)
	done := make(chan struct{}, len(fns))
	c, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: int(port)})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	from := c.LocalAddr().(*net.UDPAddr).AddrPort()
	for _, p := range [][]byte{{}, {1, 1}, {0, 9}, {5, 9}, {255}, {2, 2}, {}, {3, 3}, {9, 9}, {}, {4, 4}} {
		if _, err := c.Write(p); err != nil {
			t.Fatal(err)
		}
	}
	// Every datagram is queued before the first read, so junk and WireGuard
	// packets always share a batch (the socket reads them two at a time with
	// receive offload): a filter that moves a packet between slots fails every
	// run, not only the runs the scheduler happens to mix.
	for _, fn := range fns {
		go func() {
			defer func() { done <- struct{}{} }()
			// Read the batch the way wireguard-go does: its own array of
			// buffers, aliased by the slice handed to the bind, and packet i
			// is bufsArrs[i][:sizes[i]], skipped when empty.
			bufsArrs := make([][]byte, b.BatchSize())
			bufs := make([][]byte, len(bufsArrs))
			for i := range bufsArrs {
				bufsArrs[i] = make([]byte, 2048)
				bufs[i] = bufsArrs[i]
			}
			sizes := make([]int, len(bufs))
			eps := make([]conn.Endpoint, len(bufs))
			for {
				n, err := fn(bufs, sizes, eps)
				if err != nil {
					return
				}
				for i := 0; i < n; i++ {
					if sizes[i] == 0 {
						continue
					}
					got <- received{bufsArrs[i][0], netip.MustParseAddrPort(eps[i].DstToString())}
				}
			}
		}()
	}
	// Read up to the type 4 packet, the last on the wire (its empty datagram
	// sits before it), and compare the whole sequence: a lost packet fails at
	// once instead of waiting for a fourth that never comes.
	var order []byte
	for {
		r, ok := testwait.Recv(t, got, "the type 4 WireGuard packet through the filter")
		if !ok {
			break
		}
		order = append(order, r.first)
		if r.from.Port() != from.Port() {
			t.Errorf("source %v, want %v", r.from, from)
		}
		if r.first == 4 {
			break
		}
	}
	if !slices.Equal(order, []byte{1, 2, 3, 4}) {
		t.Fatalf("WireGuard types through the filter: %v, want [1 2 3 4]", order)
	}
	// The last kept packet follows every dropped one on the wire, so the
	// count is final once the fourth has arrived.
	wantDropped := uint64(4)
	if runtime.GOOS != "linux" {
		wantDropped += 3 // the empty datagrams reach the first byte filter
	}
	if d := b.Dropped(); d != wantDropped {
		t.Errorf("dropped %d, want %d", d, wantDropped)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	for range fns {
		testwait.Recv(t, done, "a receive function to stop")
	}
}
