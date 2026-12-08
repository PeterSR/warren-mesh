package spike

import (
	"context"
	"crypto/sha256"
	"io"
	"math/rand/v2"
	"net"
	"net/netip"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wgbind"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// streamBytes is the size of the stream the gate carries (gate item 3).
const streamBytes = 16 << 20

func loopback(port uint16) netip.AddrPort {
	return netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), port)
}

// forwarderSeed is the seed of the forwarder's drops: 7, or the number in
// WARREN_SPIKE_SEED, so a failing run can be repeated with the same drops. It
// is logged.
func forwarderSeed(t *testing.T) uint64 {
	t.Helper()
	seed := uint64(7)
	if v := os.Getenv("WARREN_SPIKE_SEED"); v != "" {
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			t.Fatalf("WARREN_SPIKE_SEED %q: %v", v, err)
		}
		seed = n
	}
	t.Logf("forwarder seed %d (set WARREN_SPIKE_SEED to repeat a run)", seed)
	return seed
}

func newPair(t *testing.T) (a, b *Node) {
	t.Helper()
	a, err := NewNode(netip.MustParseAddr("10.1.0.1"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.Close)
	b, err = NewNode(netip.MustParseAddr("10.1.0.2"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Close)
	return a, b
}

func ports(t *testing.T, a, b *Node) (pa, pb uint16) {
	t.Helper()
	pa, err := a.ListenPort()
	if err != nil {
		t.Fatal(err)
	}
	pb, err = b.ListenPort()
	if err != nil {
		t.Fatal(err)
	}
	return pa, pb
}

// echo carries one request through the tunnel from a to b and back.
func echo(t *testing.T, a, b *Node) { echoOn(t, a, b, 7000) }

// echoOn is echo on a given port of b.
func echoOn(t *testing.T, a, b *Node, port uint16) {
	t.Helper()
	ln, err := b.Net.ListenTCPAddrPort(netip.AddrPortFrom(b.Addr, port))
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	done := make(chan error, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			done <- err
			return
		}
		defer c.Close()
		_, err = io.Copy(c, c)
		done <- err
	}()
	ctx, cancel := context.WithTimeout(context.Background(), testwait.Timeout())
	defer cancel()
	c, err := a.Net.DialContextTCPAddrPort(ctx, netip.AddrPortFrom(b.Addr, port))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 4)
	if _, err := io.ReadFull(c, got); err != nil || string(got) != "ping" {
		t.Fatalf("echo: %q %v", got, err)
	}
	c.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// TestRoamingThroughCandidateSet asserts the premise of the candidate-set
// design (wg-link design 5.11): with the peer written as a set of one dead
// and one real address, the handshake completes and WireGuard's roaming
// replaces the set by the address that answered, on both sides, without the
// bind doing anything.
func TestRoamingThroughCandidateSet(t *testing.T) {
	a, b := newPair(t)
	pa, pb := ports(t, a, b)

	dead, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}) // never answers; read only to see what it is sent
	if err != nil {
		t.Fatal(err)
	}
	defer dead.Close()

	// What the dead socket receives: a send to a set reaches every candidate.
	deadGot := make(chan []byte, 8)
	go func() {
		buf := make([]byte, 2048)
		for {
			n, _, err := dead.ReadFromUDP(buf)
			if err != nil {
				return
			}
			select {
			case deadGot <- append([]byte(nil), buf[:n]...):
			default:
			}
		}
	}()

	a.Bind.SetCandidates(b.Public, []netip.AddrPort{dead.LocalAddr().(*net.UDPAddr).AddrPort(), loopback(pb)}, nil)
	if err := a.AddPeer(b, wgbind.SetPrefix+b.Public); err != nil {
		t.Fatal(err)
	}
	if err := b.AddPeer(a, ""); err != nil { // b has no endpoint for a: it learns one
		t.Fatal(err)
	}
	if ep, _ := a.PeerEndpoint(b); ep != wgbind.SetPrefix+b.Public {
		t.Fatalf("before any packet a holds %q", ep)
	}

	echo(t, a, b)

	// The dead candidate was sent the handshake initiation too (message type 1).
	if p, _ := testwait.Recv(t, deadGot, "the dead candidate to receive a packet"); len(p) == 0 || p[0] != 1 {
		t.Errorf("the dead candidate's first packet is %v, want a handshake initiation (type 1)", p)
	}

	testwait.For(t, "a's endpoint for b to roam to b's real address", func() bool {
		ep, _ := a.PeerEndpoint(b)
		return ep == loopback(pb).String()
	})
	testwait.For(t, "b to learn a's address from a's packets", func() bool {
		ep, _ := b.PeerEndpoint(a)
		return ep == loopback(pa).String()
	})
}

// carryStream sends streamBytes of seeded data from a to b through the
// tunnel and checks its length and digest.
func carryStream(t *testing.T, a, b *Node, port uint16) {
	t.Helper()
	ln, err := b.Net.ListenTCPAddrPort(netip.AddrPortFrom(b.Addr, port))
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	type result struct {
		sum [sha256.Size]byte
		n   int64
		err error
	}
	got := make(chan result, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			got <- result{err: err}
			return
		}
		defer c.Close()
		h := sha256.New()
		n, err := io.Copy(h, c)
		var r result
		copy(r.sum[:], h.Sum(nil))
		r.n, r.err = n, err
		got <- r
	}()

	ctx, cancel := context.WithTimeout(context.Background(), testwait.Timeout())
	defer cancel()
	c, err := a.Net.DialContextTCPAddrPort(ctx, netip.AddrPortFrom(b.Addr, port))
	if err != nil {
		t.Fatal(err)
	}
	want := sha256.New()
	rng := rand.NewChaCha8([32]byte{1, 2, 3})
	chunk := make([]byte, 32<<10)
	for sent := 0; sent < streamBytes; sent += len(chunk) {
		rng.Read(chunk)
		want.Write(chunk)
		if _, err := c.Write(chunk); err != nil {
			t.Fatalf("write at %d: %v", sent, err)
		}
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	r, _ := testwait.Recv(t, got, "the receiver to see the end of the stream")
	if r.err != nil {
		t.Fatal(r.err)
	}
	if r.n != streamBytes {
		t.Fatalf("received %d bytes, want %d", r.n, streamBytes)
	}
	if string(r.sum[:]) != string(want.Sum(nil)) {
		t.Fatal("the stream arrived with the wrong content")
	}
}

// TestStreamThroughLossyForwarder carries streamBytes through a seeded
// lossy relay between two devices that each know the other only by a
// candidate set of the relay's face, and compares the digest of what
// arrived. The relay is the only path, so a pass shows roaming pinned the
// relay's addresses and that gVisor's TCP recovered from the drops.
func TestStreamThroughLossyForwarder(t *testing.T) {
	a, b := newPair(t)
	pa, pb := ports(t, a, b)
	f, err := newForwarder(loopback(pa), loopback(pb), forwarderSeed(t), 10)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	a.Bind.SetCandidates(b.Public, []netip.AddrPort{f.AddrA()}, nil)
	b.Bind.SetCandidates(a.Public, []netip.AddrPort{f.AddrB()}, nil)
	if err := a.AddPeer(b, wgbind.SetPrefix+b.Public); err != nil {
		t.Fatal(err)
	}
	if err := b.AddPeer(a, wgbind.SetPrefix+a.Public); err != nil {
		t.Fatal(err)
	}

	carryStream(t, a, b, 8000)
	if f.droppedCount(dirAtoB)+f.droppedCount(dirBtoA) == 0 {
		t.Error("the forwarder dropped nothing; the loss path was not exercised")
	}
	if ep, _ := a.PeerEndpoint(b); ep != f.AddrA().String() {
		t.Errorf("a's endpoint for b is %q, want the forwarder's %s", ep, f.AddrA())
	}
	if ep, _ := b.PeerEndpoint(a); ep != f.AddrB().String() {
		t.Errorf("b's endpoint for a is %q, want the forwarder's %s", ep, f.AddrB())
	}
}

// TestFanOutReachesEveryCandidateAndPinsTheAnswerer is the fan-out case of
// the design (10.2) at WireGuard level: a's first handshake initiation goes to
// all three candidates, two of them dead, and the one that answered becomes
// the endpoint.
func TestFanOutReachesEveryCandidateAndPinsTheAnswerer(t *testing.T) {
	a, b := newPair(t)
	_, pb := ports(t, a, b)
	var dead [2]*net.UDPConn
	var full []netip.AddrPort
	for i := range dead {
		c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		dead[i] = c
		full = append(full, c.LocalAddr().(*net.UDPAddr).AddrPort())
	}
	full = append(full, loopback(pb))
	a.Bind.SetCandidates(b.Public, full, full[:1])
	if err := a.AddPeer(b, wgbind.SetPrefix+b.Public); err != nil {
		t.Fatal(err)
	}
	if err := b.AddPeer(a, ""); err != nil {
		t.Fatal(err)
	}
	echo(t, a, b)

	const initiationSize = 148
	for i, c := range dead {
		c.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok safety-net bound on a blocking read
		buf := make([]byte, 2048)
		n, _, err := c.ReadFromUDPAddrPort(buf)
		if err != nil {
			t.Fatalf("dead candidate %d never saw the initiation: %v", i, err)
		}
		if n != initiationSize || buf[0] != 1 {
			t.Errorf("dead candidate %d got %d bytes of type %d, want a %d byte initiation", i, n, buf[0], initiationSize)
		}
	}
	testwait.For(t, "a to pin the candidate that answered", func() bool {
		ep, _ := a.PeerEndpoint(b)
		return ep == loopback(pb).String()
	})
}

// TestLearnedEndpointSurvivesSetChangesAndRoams: the forwarder is the only
// path between the two devices, in both directions, from the start, so no
// packet can reach either from the other's real address. Once the handshake
// has completed and a has learned the forwarder's first a face, a change to
// a's set does not touch the learned endpoint. Then the forwarder's own pump
// moves b's traffic to a second a face; one echo makes a roam there, and
// nothing can move it back because nothing is sent from the first face any
// more.
func TestLearnedEndpointSurvivesSetChangesAndRoams(t *testing.T) {
	a, b := newPair(t)
	pa, pb := ports(t, a, b)
	f, err := newForwarder(loopback(pa), loopback(pb), 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	a.Bind.SetCandidates(b.Public, []netip.AddrPort{f.AddrA()}, nil)
	b.Bind.SetCandidates(a.Public, []netip.AddrPort{f.AddrB()}, nil)
	if err := a.AddPeer(b, wgbind.SetPrefix+b.Public); err != nil {
		t.Fatal(err)
	}
	if err := b.AddPeer(a, wgbind.SetPrefix+a.Public); err != nil {
		t.Fatal(err)
	}
	echo(t, a, b) // the handshake completes, and both sides carry data
	testwait.For(t, "a to learn the forwarder's first face", func() bool {
		ep, _ := a.PeerEndpoint(b)
		return ep == f.AddrA().String()
	})

	// Changing the set does not move a learned endpoint.
	a.Bind.SetCandidates(b.Public, []netip.AddrPort{loopback(pb)}, nil)
	if ep, _ := a.PeerEndpoint(b); ep != f.AddrA().String() {
		t.Fatalf("a set change moved the learned endpoint to %q", ep)
	}

	second := f.moveAFace()
	echoOn(t, a, b, 7001) // b's replies now reach a from the second face
	testwait.For(t, "a's endpoint to roam to the second face", func() bool {
		ep, _ := a.PeerEndpoint(b)
		return ep == second.String()
	})
}

// TestResetToTheSet is the plugin's 180 s reset at the UAPI: a peer with a
// concrete endpoint that never sent gets the set endpoint written again, and
// reads it back. There is no keypair yet, so the first send is an initiation,
// and it must go to the set's candidate and not to the old endpoint. No
// traffic exists that could teach the peer an address in between.
func TestResetToTheSet(t *testing.T) {
	a, b := newPair(t)
	old, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	cand, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer cand.Close()
	if err := a.AddPeer(b, old.LocalAddr().(*net.UDPAddr).AddrPort().String()); err != nil {
		t.Fatal(err)
	}
	if ep, _ := a.PeerEndpoint(b); ep != old.LocalAddr().String() {
		t.Fatalf("a holds %q", ep)
	}
	a.Bind.SetCandidates(b.Public, []netip.AddrPort{cand.LocalAddr().(*net.UDPAddr).AddrPort()}, nil)
	if err := a.Dev.IpcSet("public_key=" + b.Public + "\nendpoint=" + wgbind.SetPrefix + b.Public + "\n"); err != nil {
		t.Fatal(err)
	}
	if ep, _ := a.PeerEndpoint(b); ep != wgbind.SetPrefix+b.Public {
		t.Fatalf("after the reset a holds %q", ep)
	}

	// One dial from a to b's tunnel address makes a initiate; the initiation
	// goes to the set's candidate.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second) // testwait:ok the dial is expected to fail; it only has to start an initiation
	defer cancel()
	go a.Net.DialContextTCPAddrPort(ctx, netip.AddrPortFrom(b.Addr, 9)) //nolint
	cand.SetReadDeadline(time.Now().Add(testwait.Timeout()))            // testwait:ok safety-net bound on a blocking read
	buf := make([]byte, 2048)
	n, _, err := cand.ReadFromUDPAddrPort(buf)
	if err != nil {
		t.Fatalf("the candidate never saw an initiation: %v", err)
	}
	if n != 148 || buf[0] != 1 {
		t.Fatalf("candidate got %d bytes of type %d, want a 148 byte initiation", n, buf[0])
	}
}

// TestJunkBeforeTrafficDoesNotStallTheTunnel queues a few dozen datagrams that
// are not WireGuard at b's port before any traffic, then runs one echo. The
// junk is ahead of b's first WireGuard packet in the same socket, so a receive
// filter that moves packets between slots would lose or mangle it. The wait is
// on the exact count: b drops what was sent, and the echo arrives. This is a
// smoke test: whether the receive ever reads a junk and a WireGuard datagram in
// one batch depends on how fast the reader is, so it catches a filter that
// moves packets only on some runs (about one in three or four). The test that
// forces mixed batches is the bind's own TestReceiveFilter.
func TestJunkBeforeTrafficDoesNotStallTheTunnel(t *testing.T) {
	a, b := newPair(t)
	_, pb := ports(t, a, b)
	a.Bind.SetCandidates(b.Public, []netip.AddrPort{loopback(pb)}, nil)
	if err := a.AddPeer(b, wgbind.SetPrefix+b.Public); err != nil {
		t.Fatal(err)
	}
	if err := b.AddPeer(a, ""); err != nil {
		t.Fatal(err)
	}
	junk, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: int(pb)})
	if err != nil {
		t.Fatal(err)
	}
	defer junk.Close()
	// Two datagrams the bind drops, then one it passes on and the device
	// drops (type 1, but no handshake). The receive reads two at a time, and
	// a period of three puts a dropped datagram directly before a passed one
	// in a batch at one of the alignments.
	for i := 0; i < junkDatagrams/2; i++ {
		for _, p := range [][]byte{{0xff, byte(i), 0, 0}, {0xfe, byte(i), 0, 0}, {1, byte(i), 0, 0}} {
			if _, err := junk.Write(p); err != nil {
				t.Fatal(err)
			}
		}
	}
	echo(t, a, b)
	testwait.For(t, "b to count every junk datagram as dropped", func() bool {
		return b.Bind.Dropped() == junkDatagrams
	})
}

// junkDatagrams is how many datagrams the bind drops that the test sends (a
// third as many again pass the bind): few enough that b's socket buffer cannot
// overflow, which would lose some and break the exact count.
const junkDatagrams = 64
