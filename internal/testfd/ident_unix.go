//go:build unix

package testfd

import (
	"fmt"
	"syscall"
)

const canIdentify = true

// identify is what fd refers to, by fstat. fstat gives a socket that is not
// a unix one the device and inode 0 on macOS, which would make every TCP
// socket the same file, so a socket with no inode is identified by its
// address family, type and the addresses at both ends (a socket can be told
// apart by its connection however many descriptors refer to it).
func identify(fd int) (ID, error) {
	var st syscall.Stat_t
	if err := syscall.Fstat(fd, &st); err != nil {
		return ID{}, err
	}
	id := ID{Dev: uint64(st.Dev), Ino: uint64(st.Ino)} //nolint:unconvert // the types differ by platform
	if st.Mode&syscall.S_IFMT == syscall.S_IFSOCK && id.Ino == 0 {
		id.Addr = socketAddrs(fd)
	}
	return id, nil
}

func socketAddrs(fd int) string {
	typ, _ := syscall.GetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_TYPE)
	local, _ := syscall.Getsockname(fd)
	peer, _ := syscall.Getpeername(fd) // an error for a listener: no peer
	return fmt.Sprintf("type %d %s -> %s", typ, sockaddr(local), sockaddr(peer))
}

func sockaddr(sa syscall.Sockaddr) string {
	switch a := sa.(type) {
	case *syscall.SockaddrInet4:
		return fmt.Sprintf("%v:%d", a.Addr, a.Port)
	case *syscall.SockaddrInet6:
		return fmt.Sprintf("[%v%%%d]:%d", a.Addr, a.ZoneId, a.Port)
	case *syscall.SockaddrUnix:
		return "unix:" + a.Name
	}
	return "-"
}
