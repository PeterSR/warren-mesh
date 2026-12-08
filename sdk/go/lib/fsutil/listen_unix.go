//go:build !windows

package fsutil

import (
	"crypto/rand"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"syscall"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/handover"
)

// listenPlaced makes a Unix socket that is already listening by the time
// its name appears in dir. net.Listen binds and then listens, and between
// the two a client that sees the new file gets ECONNREFUSED. So the socket
// is bound and listening under a hidden temporary name first, and place
// then renames it to its real name, which replaces any file there in one
// step. The temporary name is no longer than name, so it fits wherever
// name does. The listener does not unlink anything on Close.
func listenPlaced(dir, name string, place func(tmp string) error) (*net.UnixListener, error) {
	for attempt := 0; ; attempt++ {
		tmp := tempSockName(len(name))
		ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: filepath.Join(dir, tmp), Net: "unix"})
		if errors.Is(err, syscall.EADDRINUSE) && attempt < 8 {
			continue // a leftover with the same random name
		}
		if err != nil {
			return nil, err
		}
		ln.SetUnlinkOnClose(false)
		if err := place(tmp); err != nil {
			_ = ln.Close()
			_ = os.Remove(filepath.Join(dir, tmp))
			return nil, err
		}
		return ln, nil
	}
}

// tempSockName returns a hidden random name of n bytes (at least 2).
func tempSockName(n int) string {
	const chars = "abcdefghijklmnopqrstuvwxyz0123456789"
	b := make([]byte, max(n, 2))
	_, _ = rand.Read(b)
	for i := range b {
		b[i] = chars[int(b[i])%len(chars)]
	}
	b[0] = '.'
	return string(b)
}

// ListenUnix listens on a Unix socket at path that accepts connections from
// the moment the path exists (see listenPlaced), replacing a file a
// previous run left there. Close removes path, but only while path is still this listener's
// own socket: a newer listener that has been placed over it is left alone.
func ListenUnix(path string) (net.Listener, error) { return ListenUnixMode(path, 0) }

// ListenUnixMode is ListenUnix with the socket's permission bits set to mode
// before its name appears, so a client never sees the umask's mode. A mode of
// zero leaves the permissions the system gave the socket.
func ListenUnixMode(path string, mode os.FileMode) (net.Listener, error) {
	dir, name := filepath.Split(path)
	var own os.FileInfo
	ln, err := listenPlaced(dir, name, func(tmp string) error {
		t := filepath.Join(dir, tmp)
		if mode != 0 {
			if err := os.Chmod(t, mode); err != nil {
				return err
			}
		}
		fi, err := os.Lstat(t)
		if err != nil {
			return err
		}
		own = fi // a rename keeps the inode
		return os.Rename(t, path)
	})
	if err != nil {
		return nil, err
	}
	return &placedListener{UnixListener: ln, path: path, own: own}, nil
}

type placedListener struct {
	*net.UnixListener
	path   string
	own    os.FileInfo
	unlink sync.Once
}

// Accept is the listener's Accept with the connection read through
// handover.Guard (see DialUnix for why every unix connection is).
func (l *placedListener) Accept() (net.Conn, error) {
	c, err := l.UnixListener.AcceptUnix()
	if err != nil {
		return nil, err
	}
	return handover.Guard(c), nil
}

// Close closes the listener and unlinks path if it is still this listener's
// socket. The check and the unlink are two steps, so a socket placed in
// between is lost; that needs a new listener to arrive in the instant of the
// old one's close, and the new listener's own clients reconnect.
func (l *placedListener) Close() error {
	l.unlink.Do(func() {
		if fi, err := os.Lstat(l.path); err == nil && os.SameFile(fi, l.own) {
			_ = os.Remove(l.path)
		}
	})
	return l.UnixListener.Close()
}
