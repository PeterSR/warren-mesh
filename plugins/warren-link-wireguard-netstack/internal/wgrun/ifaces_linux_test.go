package wgrun

import (
	"encoding/binary"
	"net/netip"
	"syscall"
	"testing"
)

func nlAddrMsg(index uint32, flags byte, flagsAttr *uint32, addr netip.Addr) []byte {
	var body []byte
	body = append(body, syscall.AF_INET6, 64, flags, 0)
	body = binary.NativeEndian.AppendUint32(body, index)
	attr := func(typ uint16, v []byte) {
		l := 4 + len(v)
		body = binary.NativeEndian.AppendUint16(body, uint16(l))
		body = binary.NativeEndian.AppendUint16(body, typ)
		body = append(body, v...)
		for len(body)%4 != 0 {
			body = append(body, 0)
		}
	}
	a16 := addr.As16()
	attr(1, a16[:]) // IFA_ADDRESS
	if flagsAttr != nil {
		attr(8, binary.NativeEndian.AppendUint32(nil, *flagsAttr)) // IFA_FLAGS
	}
	var msg []byte
	msg = binary.NativeEndian.AppendUint32(msg, uint32(16+len(body)))
	msg = binary.NativeEndian.AppendUint16(msg, 20) // RTM_NEWADDR
	msg = binary.NativeEndian.AppendUint16(msg, 0)
	msg = binary.NativeEndian.AppendUint32(msg, 0)
	msg = binary.NativeEndian.AppendUint32(msg, 0)
	return append(msg, body...)
}

func TestParseTemporary(t *testing.T) {
	perm := netip.MustParseAddr("2001:db8::1")
	tempOld := netip.MustParseAddr("2001:db8::2") // flag in the short header field
	tempNew := netip.MustParseAddr("2001:db8::3") // flag only in IFA_FLAGS
	both := uint32(0x01 | 0x400)
	none := uint32(0x400)
	var rib []byte
	rib = append(rib, nlAddrMsg(2, 0, &none, perm)...)
	rib = append(rib, nlAddrMsg(2, 0x01, nil, tempOld)...)
	rib = append(rib, nlAddrMsg(3, 0, &both, tempNew)...)
	got := parseTemporary(rib)
	if got[tempKey{2, perm}] || !got[tempKey{2, tempOld}] || !got[tempKey{3, tempNew}] || len(got) != 2 {
		t.Errorf("%v", got)
	}
	if len(parseTemporary([]byte{1, 2, 3})) != 0 {
		t.Error("a short message was parsed")
	}
}

func TestTemporaryAddrsReadsTheKernel(t *testing.T) {
	_ = temporaryAddrs() // no failure, whatever the host has
}
