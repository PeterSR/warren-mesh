package wgrun

import (
	"crypto/sha256"
	"io"
	"math/rand/v2"
	"net"
	"net/netip"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// lossBytes is what the packet loss test carries through the forwarder.
const lossBytes = 16 << 20

// lossForwarder is a UDP relay between two plugins, the only path between
// them. A packet that arrives on the face that a's advert names goes out of
// the other face to b, and the other way round. Whether a packet is dropped
// is decided by a function of the seed, the direction, the first byte (the
// WireGuard message type) and the count of packets of that type seen so far
// in that direction, so a seed reproduces which packets of each kind were
// dropped, though not the interleaving. Only transport data (type 4) is
// dropped, so a run does not add WireGuard's real-time handshake retransmit
// wait to a test that is repeated many times.
type lossForwarder struct {
	toA, toB     atomic.Pointer[netip.AddrPort] // the real binds
	faceA, faceB *net.UDPConn                   // what a sends to b arrives on faceA; what b sends to a, on faceB
	seed         uint64
	perMille     uint64
	counters     [2][256]atomic.Uint64
	dropped      [2]atomic.Uint64
	wg           sync.WaitGroup
}

// newLossForwarder binds the two faces. forB is the face b's advert names
// (packets a sends to it go to b); forA is the face a's advert names.
func newLossForwarder(t *testing.T, seed, perMille uint64) *lossForwarder {
	t.Helper()
	f := &lossForwarder{seed: seed, perMille: perMille}
	var err error
	if f.faceA, err = net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}); err != nil {
		t.Fatal(err)
	}
	if f.faceB, err = net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}); err != nil {
		f.faceA.Close()
		t.Fatal(err)
	}
	f.wg.Add(2)
	go f.pump(f.faceA, f.faceB, &f.toB, 0)
	go f.pump(f.faceB, f.faceA, &f.toA, 1)
	t.Cleanup(func() {
		f.faceA.Close()
		f.faceB.Close()
		f.wg.Wait()
	})
	return f
}

func (f *lossForwarder) pump(in, out *net.UDPConn, to *atomic.Pointer[netip.AddrPort], dir int) {
	defer f.wg.Done()
	buf := make([]byte, 65535)
	for {
		n, _, err := in.ReadFromUDPAddrPort(buf)
		if err != nil {
			return
		}
		dst := to.Load()
		if n == 0 || dst == nil {
			continue
		}
		typ := buf[0]
		c := f.counters[dir][typ].Add(1) - 1
		if typ == 4 && mix(f.seed, uint64(dir), uint64(typ), c)%1000 < f.perMille {
			f.dropped[dir].Add(1)
			continue
		}
		_, _ = out.WriteToUDPAddrPort(buf[:n], *dst)
	}
}

// mix is splitmix64 over the words.
func mix(words ...uint64) uint64 {
	var h uint64 = 0x9e3779b97f4a7c15
	for _, w := range words {
		h += w + 0x9e3779b97f4a7c15
		h = (h ^ (h >> 30)) * 0xbf58476d1ce4e5b9
		h = (h ^ (h >> 27)) * 0x94d049bb133111eb
		h ^= h >> 31
	}
	return h
}

// lossSeed is 7, or the number in WARREN_WG_SEED, so a failing run can be
// repeated with the same drops. It is logged.
func lossSeed(t *testing.T) uint64 {
	t.Helper()
	seed := uint64(7)
	if v := os.Getenv("WARREN_WG_SEED"); v != "" {
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			t.Fatalf("WARREN_WG_SEED %q: %v", v, err)
		}
		seed = n
	}
	t.Logf("forwarder seed %d (set WARREN_WG_SEED to repeat a run)", seed)
	return seed
}

// TestPacketLossStream is the design's packet loss pair test (10.2): two
// plugins that reach each other only through a seeded lossy relay carry
// 16 MiB through one channel, and the digest of what arrived is compared. A
// pass shows that the plugins pinned the relay's addresses and that gVisor's
// TCP recovered from the drops. It is gate item 3 of section 5.3 as well.
func TestPacketLossStream(t *testing.T) {
	if testing.Short() {
		t.Skip("16 MiB through a lossy relay")
	}
	a, b := newNode(t, "a"), newNode(t, "b")
	f := newLossForwarder(t, lossSeed(t), 10)
	// A reaches b on faceA, and b reaches a on faceB.
	a.cfg = map[string]any{"listenPort": 0, "endpoints": []string{face(f.faceB).String()}}
	b.cfg = map[string]any{"listenPort": 0, "endpoints": []string{face(f.faceA).String()}}
	a.start(true)
	b.start(true)
	lo := netip.MustParseAddr("127.0.0.1")
	toA, toB := netip.AddrPortFrom(lo, a.h.Port()), netip.AddrPortFrom(lo, b.h.Port())
	f.toA.Store(&toA)
	f.toB.Store(&toB)
	connect(t, a, b)

	c := dial(t, a, b.key())
	in, _ := testwait.Recv(t, b.fake.Incoming(), "b incoming channel")
	type result struct {
		sum [sha256.Size]byte
		n   int64
		err error
	}
	got := make(chan result, 1)
	go func() {
		h := sha256.New()
		n, err := io.Copy(h, in.Conn)
		var r result
		copy(r.sum[:], h.Sum(nil))
		r.n, r.err = n, err
		got <- r
	}()
	want := sha256.New()
	rng := rand.NewChaCha8([32]byte{1, 2, 3})
	chunk := make([]byte, 32<<10)
	for sent := 0; sent < lossBytes; sent += len(chunk) {
		rng.Read(chunk)
		want.Write(chunk)
		// A write that stalls fails with a message instead of hanging until
		// the test binary's timeout.
		if err := c.SetWriteDeadline(time.Now().Add(testwait.Timeout())); err != nil { // testwait:ok a bound on one write, so a stall fails with a message
			t.Fatal(err)
		}
		if _, err := c.Write(chunk); err != nil {
			t.Fatalf("write at %d of %d bytes (stalled or failed): %v", sent, lossBytes, err)
		}
	}
	if err := c.(halfCloser).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	r, _ := testwait.Recv(t, got, "the receiver to see the end of the stream")
	if r.err != nil {
		t.Fatal(r.err)
	}
	if r.n != lossBytes {
		t.Fatalf("received %d bytes, want %d", r.n, lossBytes)
	}
	if string(r.sum[:]) != string(want.Sum(nil)) {
		t.Fatal("the stream arrived with the wrong content")
	}
	if f.dropped[0].Load()+f.dropped[1].Load() == 0 {
		t.Error("the forwarder dropped nothing; the loss path was not exercised")
	}
}
