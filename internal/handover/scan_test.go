//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package handover

import (
	"encoding/binary"
	"slices"
	"syscall"
	"testing"
	"unsafe"
)

// cmsg is one control message with the given type and data, padded as the
// kernel pads it.
func cmsg(typ int32, data []byte) []byte {
	var h syscall.Cmsghdr
	h.Level, h.Type = syscall.SOL_SOCKET, typ
	h.SetLen(syscall.CmsgLen(len(data)))
	b := make([]byte, syscall.CmsgSpace(len(data)))
	copy(b, unsafe.Slice((*byte)(unsafe.Pointer(&h)), syscall.SizeofCmsghdr))
	copy(b[syscall.CmsgLen(0):], data)
	return b
}

func ints(fds ...int) []byte {
	var b []byte
	for _, fd := range fds {
		b = binary.NativeEndian.AppendUint32(b, uint32(fd))
	}
	return b
}

func rightsOf(fds ...int) []byte { return cmsg(syscall.SCM_RIGHTS, ints(fds...)) }

// scanRights returns every descriptor number it can find, whatever shape the
// control data has, so the receiver can close them all.
func TestScanRights(t *testing.T) {
	three := rightsOf(7, 8, 9)
	if !slices.Equal(three, syscall.UnixRights(7, 8, 9)) {
		t.Fatal("the test's messages differ from the library's")
	}
	cases := []struct {
		name string
		oob  []byte
		want []int
	}{
		{"none", nil, nil},
		{"empty", []byte{}, nil},
		{"one", rightsOf(5), []int{5}},
		{"two", rightsOf(5, 6), []int{5, 6}},
		// The darwin shape: the header claims three descriptors, the buffer
		// holds one.
		{"truncated, header claims more than the buffer", three[:syscall.CmsgLen(4)], []int{7}},
		{"truncated in the middle of a descriptor", three[:syscall.CmsgLen(4)+2], []int{7}},
		{"truncated inside the header", three[:syscall.SizeofCmsghdr-3], nil},
		{"header only", three[:syscall.CmsgLen(0)], nil},
		{"several messages", slices.Concat(rightsOf(1), rightsOf(2, 3), rightsOf(4)), []int{1, 2, 3, 4}},
		{"another type between", slices.Concat(rightsOf(1), cmsg(syscall.SCM_RIGHTS+7, ints(99)), rightsOf(4)), []int{1, 4}},
		{"whole, then truncated", slices.Concat(rightsOf(1), three[:syscall.CmsgLen(8)]), []int{1, 7, 8}},
		{"garbage", []byte("this is not control data at all, not even close, no"), nil},
		{"zeros", make([]byte, 64), nil},
		{"a length too short to be a header", slices.Concat(rightsOf(1), make([]byte, 32)), []int{1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := scanRights(tc.oob); !slices.Equal(got, tc.want) {
				t.Fatalf("scanRights = %v, want %v", got, tc.want)
			}
		})
	}
}

// Whatever bytes it is given, scanRights stays inside them.
func TestScanRightsStaysInsideTheBuffer(t *testing.T) {
	base := slices.Concat(rightsOf(1, 2), rightsOf(3))
	for i := range base {
		for _, v := range []byte{0, 0x7f, 0xff} {
			b := slices.Clone(base)
			b[i] = v
			for n := range len(b) + 1 {
				scanRights(b[:n])
			}
		}
	}
}
