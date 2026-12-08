//go:build linux

package wgbind

import (
	"fmt"
	"strings"
	"sync/atomic"
	"syscall"
	_ "unsafe" // for the go:linkname below

	"golang.org/x/sys/unix"
)

// emptyDatagramFilter is a classic BPF program for a UDP socket that drops
// datagrams with an empty payload before they are queued, so wireguard-go's
// batch read never sees them (UP-1: its receive offload split ends a batch at
// a zero-length message). For a UDP socket the filter runs with the data at
// the UDP header, so the packet length counts the 8-byte header; only a length
// of 8 or less (an empty payload) is dropped. Everything else is accepted
// whole. Side cost: with any socket filter attached the kernel verifies the
// UDP checksum before queueing instead of during the copy, which is free with
// receive checksum offload.
var emptyDatagramFilter = []unix.SockFilter{
	{Code: unix.BPF_LD | unix.BPF_W | unix.BPF_LEN},                      // A = packet length
	{Code: unix.BPF_JMP | unix.BPF_JGT | unix.BPF_K, Jt: 0, Jf: 1, K: 8}, // A > 8 ? next : drop
	{Code: unix.BPF_RET | unix.BPF_K, K: 0xffffffff},                     // accept
	{Code: unix.BPF_RET | unix.BPF_K, K: 0},                              // drop
}

// attachFilter installs the filter on a socket; tests replace it to fail the
// attach. Tests that touch attachFilter or filterOff are process-global and
// must not use t.Parallel.
var attachFilter = attachEmptyDatagramFilter

// filterOff turns the hook off, for the one test that needs the unfiltered
// bug. Never set outside tests.
var filterOff atomic.Bool

func attachEmptyDatagramFilter(fd int) error {
	prog := unix.SockFprog{Len: uint16(len(emptyDatagramFilter)), Filter: &emptyDatagramFilter[0]}
	return unix.SetsockoptSockFprog(fd, unix.SOL_SOCKET, unix.SO_ATTACH_FILTER, &prog)
}

// controlFns is wireguard-go's list of functions its listen config runs on
// every socket before bind (conn/controlfns.go, element type
// func(network, address string, c syscall.RawConn) error). It is pulled in
// with go:linkname because the bind keeps its sockets private on Linux and
// attaching before bind is the only way to leave no window in which an empty
// datagram can be queued, with no fd hunting and a failed attach failing the
// listen (so Open fails closed). Checked against
// golang.zx2c4.com/wireguard v0.0.0-20261024220952-b3bc704ef0ee on Go 1.26.11.
// A wireguard-go upgrade MUST re-check this. A rename still builds and links
// (the linkname then defines an orphan variable), so init panics if the list
// is empty before our append: wireguard-go always appends its own hooks
// first on Linux, so a rename fails at startup in every binary. A changed
// element type or a list no longer used compiles silently; the tests
// (TestOpenedSocketsDropEmpty, TestZeroLengthDatagramRepro) fail then.
//
//go:linkname controlFns golang.zx2c4.com/wireguard/conn.controlFns
var controlFns []func(network, address string, c syscall.RawConn) error

func init() {
	if len(controlFns) == 0 {
		panic("wgbind: wireguard-go conn.controlFns is not reachable through the linkname (renamed or moved?); re-check guard_linux.go")
	}
	controlFns = append(controlFns, func(network, address string, c syscall.RawConn) error {
		if !strings.HasPrefix(network, "udp") || filterOff.Load() {
			return nil
		}
		var aerr error
		if err := c.Control(func(fd uintptr) { aerr = attachFilter(int(fd)) }); err != nil {
			return err
		}
		if aerr != nil {
			return fmt.Errorf("wgbind: attach empty datagram filter: %w", aerr)
		}
		return nil
	})
}
