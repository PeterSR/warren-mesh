package spike

import (
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
)

// Direction names of the forwarder's two ways.
const (
	dirAtoB = 0
	dirBtoA = 1
)

// forwarder is a UDP relay between two WireGuard binds with two faces: a
// packet from a goes out of the b face to b, a packet from b goes out of the
// a face to a. Whether a packet is dropped is decided by a function of the
// seed, the direction, the first byte (the WireGuard message type) and the
// count of packets of that type seen so far in that direction, so a seed
// reproduces which packets of each kind were dropped, though not the
// interleaving.
type forwarder struct {
	faceA, faceB *net.UDPConn
	faceA2       *net.UDPConn                // a second face toward a, see moveAFace
	outA         atomic.Pointer[net.UDPConn] // the face b's packets leave from
	addrA, addrB netip.AddrPort              // the real binds
	seed         uint64
	dropPerMille uint64

	counters [2][256]atomic.Uint64
	dropped  [2][256]atomic.Uint64
	wg       sync.WaitGroup
}

func newForwarder(addrA, addrB netip.AddrPort, seed, dropPerMille uint64) (*forwarder, error) {
	fa, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		return nil, err
	}
	fb, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		fa.Close()
		return nil, err
	}
	fa2, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		fa.Close()
		fb.Close()
		return nil, err
	}
	f := &forwarder{faceA: fa, faceB: fb, faceA2: fa2, addrA: addrA, addrB: addrB, seed: seed, dropPerMille: dropPerMille}
	f.outA.Store(fa)
	f.wg.Add(3)
	go f.pump(fa, func() *net.UDPConn { return fb }, addrB, dirAtoB)
	go f.pump(fa2, func() *net.UDPConn { return fb }, addrB, dirAtoB)
	go f.pump(fb, f.outA.Load, addrA, dirBtoA)
	return f, nil
}

// AddrA is where a sends to reach b, AddrB where b sends to reach a.
func (f *forwarder) AddrA() netip.AddrPort { return f.faceA.LocalAddr().(*net.UDPAddr).AddrPort() }
func (f *forwarder) AddrB() netip.AddrPort { return f.faceB.LocalAddr().(*net.UDPAddr).AddrPort() }

// moveAFace makes every packet the pump of the b to a way reads from now on
// leave from the second a face, and returns that face's address. Packets sent
// before leave from the first face, and the pump is one goroutine writing in
// order, so a sees the first face's packets before the second's and never
// again after.
func (f *forwarder) moveAFace() netip.AddrPort {
	f.outA.Store(f.faceA2)
	return f.faceA2.LocalAddr().(*net.UDPAddr).AddrPort()
}

func (f *forwarder) Close() {
	f.faceA.Close()
	f.faceB.Close()
	f.faceA2.Close()
	f.wg.Wait()
}

func (f *forwarder) pump(in *net.UDPConn, out func() *net.UDPConn, to netip.AddrPort, dir int) {
	defer f.wg.Done()
	buf := make([]byte, 65535)
	for {
		n, _, err := in.ReadFromUDPAddrPort(buf)
		if err != nil {
			return
		}
		if n == 0 {
			continue
		}
		typ := buf[0]
		c := f.counters[dir][typ].Add(1) - 1
		if f.drop(dir, typ, c) {
			f.dropped[dir][typ].Add(1)
			continue
		}
		out().WriteToUDPAddrPort(buf[:n], to)
	}
}

// drop is the seeded decision. Only transport data (type 4) is ever dropped
// by the spike: dropping handshakes would add WireGuard's real-time
// retransmit wait to every run of a test that is repeated fifty times.
func (f *forwarder) drop(dir int, typ byte, counter uint64) bool {
	if typ != 4 {
		return false
	}
	return mix(f.seed, uint64(dir), uint64(typ), counter)%1000 < f.dropPerMille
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

func (f *forwarder) droppedCount(dir int) uint64 { return f.dropped[dir][4].Load() }
