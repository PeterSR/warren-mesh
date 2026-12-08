package wgrun

import (
	"net"
	"net/netip"

	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wglink"
)

// ReadInterfaces reads the host's interfaces for wglink.LocalCandidates
// (design 5.14). The temporary flag of an IPv6 address is known on Linux only;
// elsewhere no address is marked and the lowest global one wins.
func ReadInterfaces() ([]wglink.Iface, error) {
	ifs, err := net.Interfaces()
	if err != nil {
		return nil, err
	}
	temp := temporaryAddrs()
	out := make([]wglink.Iface, 0, len(ifs))
	for _, ifc := range ifs {
		o := wglink.Iface{
			Name:         ifc.Name,
			Up:           ifc.Flags&net.FlagUp != 0,
			Loopback:     ifc.Flags&net.FlagLoopback != 0,
			PointToPoint: ifc.Flags&net.FlagPointToPoint != 0,
		}
		addrs, err := ifc.Addrs()
		if err != nil {
			continue
		}
		for _, a := range addrs {
			ipn, ok := a.(*net.IPNet)
			if !ok {
				continue
			}
			ip, ok := netip.AddrFromSlice(ipn.IP)
			if !ok {
				continue
			}
			ip = ip.Unmap()
			o.Addrs = append(o.Addrs, wglink.IfAddr{Addr: ip, Temporary: temp[tempKey{ifc.Index, ip}]})
		}
		out = append(out, o)
	}
	return out, nil
}

// tempKey names one address of one interface.
type tempKey struct {
	index int
	addr  netip.Addr
}
