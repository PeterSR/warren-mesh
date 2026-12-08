package fsutil

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// ChildDir pins a child directory for operations that must survive renames.
type ChildDir struct {
	file *os.File
	info os.FileInfo
	path string
}

func OpenChildDir(path string) (*ChildDir, error) {
	fd, err := unix.Open(path, unix.O_PATH|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), path)
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	if info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		f.Close()
		return nil, fmt.Errorf("%s is owned by another user", path)
	}
	return &ChildDir{file: f, info: info, path: path}, nil
}

func (d *ChildDir) Same() bool {
	info, err := os.Lstat(d.path)
	return err == nil && info.IsDir() && info.Sys().(*syscall.Stat_t).Uid == uint32(os.Geteuid()) && os.SameFile(info, d.info)
}

func (d *ChildDir) Identity() string {
	st := d.info.Sys().(*syscall.Stat_t)
	return fmt.Sprintf("%d:%d", st.Dev, st.Ino)
}

func (d *ChildDir) Close() error { return d.file.Close() }

func (d *ChildDir) pathTo(name string) string {
	return filepath.Join(fmt.Sprintf("/proc/self/fd/%d", d.file.Fd()), name)
}

// Listen makes the socket name in the directory, already listening when
// the name appears (see listenPlaced). Close leaves the file; Remove takes
// it away.
func (d *ChildDir) Listen(name string) (*net.UnixListener, error) {
	fd := int(d.file.Fd())
	return listenPlaced(d.pathTo(""), name, func(tmp string) error {
		return unix.Renameat(fd, tmp, fd, name)
	})
}

// Sockets lists the names of the sockets in the directory.
func (d *ChildDir) Sockets() []string {
	ents, _ := os.ReadDir(d.pathTo(""))
	var out []string
	for _, e := range ents {
		if e.Type()&os.ModeSocket != 0 {
			out = append(out, e.Name())
		}
	}
	return out
}

func (d *ChildDir) Remove(name string) { _ = os.Remove(d.pathTo(name)) }

// Dial opens the socket inode first. Resolving the procfd link in connect(2)
// uses that inode even if its directory entry was replaced after fstat.
func (d *ChildDir) Dial(ctx context.Context, name string) (net.Conn, error) {
	return d.dial(ctx, name, nil)
}

func (d *ChildDir) dial(ctx context.Context, name string, checked func()) (net.Conn, error) {
	fd, err := unix.Openat(int(d.file.Fd()), name, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	defer unix.Close(fd)
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return nil, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFSOCK {
		return nil, fmt.Errorf("%s is not a socket", name)
	}
	if checked != nil {
		checked()
	}
	dialer := net.Dialer{}
	return dialer.DialContext(ctx, "unix", fmt.Sprintf("/proc/self/fd/%d", fd))
}

// watchInterval is the shortest time between two reports of Watch.
var watchInterval = 100 * time.Millisecond

// Watch reports changes to the pinned directory's entries. The caller also
// probes periodically in case a filesystem does not support notifications.
func (d *ChildDir) Watch(changed func()) *os.File {
	fd, err := unix.InotifyInit1(unix.IN_CLOEXEC | unix.IN_NONBLOCK)
	if err != nil {
		return nil
	}
	_, err = unix.InotifyAddWatch(fd, d.pathTo(""), unix.IN_CREATE|unix.IN_DELETE|
		unix.IN_MOVED_FROM|unix.IN_MOVED_TO|unix.IN_ATTRIB|unix.IN_MOVE_SELF|unix.IN_DELETE_SELF)
	if err != nil {
		_ = unix.Close(fd)
		return nil
	}
	watch := os.NewFile(uintptr(fd), d.path)
	go func() {
		defer watch.Close()
		buf := make([]byte, 4096)
		for {
			if _, err := watch.Read(buf); err != nil {
				return
			}
			changed()
			// Events that arrive meanwhile queue in the kernel and come
			// out of the next read together: one call per interval.
			time.Sleep(watchInterval)
		}
	}()
	return watch
}

// mountKey identifies the mount a directory sits on. The mount id tells
// same-filesystem bind mounts apart, where st_dev does not.
type mountKey struct{ dev, mnt uint64 }

func mountOf(fd int) (mountKey, error) {
	var sx unix.Statx_t
	if err := unix.Statx(fd, "", unix.AT_EMPTY_PATH, unix.STATX_MNT_ID, &sx); err == nil && sx.Mask&unix.STATX_MNT_ID != 0 {
		return mountKey{unix.Mkdev(sx.Dev_major, sx.Dev_minor), sx.Mnt_id}, nil
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return mountKey{}, err
	}
	return mountKey{dev: uint64(st.Dev)}, nil // an old kernel: st_dev is all there is
}
