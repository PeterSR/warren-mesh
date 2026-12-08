package spike

import (
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
)

// forwarder is a UDP relay between two WireGuard binds with two faces: a
// packet from a goes out of the b face to b, a packet from b goes out of the
// a face to a. The second a face lets a test move b's traffic to a new
// address. Loss is tested with the real plugins, in internal/wgrun.
type forwarder struct {
	faceA, faceB *net.UDPConn
	faceA2       *net.UDPConn                // a second face toward a, see moveAFace
	outA         atomic.Pointer[net.UDPConn] // the face b's packets leave from
	addrA, addrB netip.AddrPort              // the real binds
	wg           sync.WaitGroup
}

func newForwarder(addrA, addrB netip.AddrPort) (*forwarder, error) {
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
	f := &forwarder{faceA: fa, faceB: fb, faceA2: fa2, addrA: addrA, addrB: addrB}
	f.outA.Store(fa)
	f.wg.Add(3)
	go f.pump(fa, func() *net.UDPConn { return fb }, addrB)
	go f.pump(fa2, func() *net.UDPConn { return fb }, addrB)
	go f.pump(fb, f.outA.Load, addrA)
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

func (f *forwarder) pump(in *net.UDPConn, out func() *net.UDPConn, to netip.AddrPort) {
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
		out().WriteToUDPAddrPort(buf[:n], to)
	}
}
