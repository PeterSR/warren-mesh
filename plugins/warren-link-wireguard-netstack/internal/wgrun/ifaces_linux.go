package wgrun

import (
	"encoding/binary"
	"net/netip"
	"syscall"

	"golang.org/x/sys/unix"
)

// ifaTemporary is IFA_F_TEMPORARY, the flag of an IPv6 privacy address.
const ifaTemporary = 0x01

// temporaryAddrs reads the IPv6 addresses that carry the temporary flag from
// the kernel (netlink). On any failure it returns none: every address then
// counts as permanent, which only widens what is advertised.
func temporaryAddrs() map[tempKey]bool {
	rib, err := syscall.NetlinkRIB(unix.RTM_GETADDR, unix.AF_INET6)
	if err != nil {
		return nil
	}
	return parseTemporary(rib)
}

// parseTemporary reads a netlink address dump (RTM_NEWADDR messages).
func parseTemporary(rib []byte) map[tempKey]bool {
	msgs, err := syscall.ParseNetlinkMessage(rib)
	if err != nil {
		return nil
	}
	out := map[tempKey]bool{}
	for _, m := range msgs {
		if m.Header.Type != unix.RTM_NEWADDR || len(m.Data) < unix.SizeofIfAddrmsg {
			continue
		}
		flags := uint32(m.Data[2])
		index := int(binary.NativeEndian.Uint32(m.Data[4:8]))
		attrs, err := syscall.ParseNetlinkRouteAttr(&m)
		if err != nil {
			continue
		}
		for _, a := range attrs {
			if a.Attr.Type != unix.IFA_FLAGS || len(a.Value) < 4 {
				continue
			}
			flags = binary.NativeEndian.Uint32(a.Value)
		}
		if flags&ifaTemporary == 0 {
			continue
		}
		for _, a := range attrs {
			if a.Attr.Type == unix.IFA_ADDRESS && len(a.Value) == 16 {
				ip, _ := netip.AddrFromSlice(a.Value)
				out[tempKey{index, ip}] = true
			}
		}
	}
	return out
}
