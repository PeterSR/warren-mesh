//go:build !linux

package fsutil

import (
	"context"
	"errors"
	"net"
	"os"
)

// The platform lacks a checked-handle Unix socket dial, so child service and
// outbound sockets fail closed when no safe binding can be made. Warren still
// creates and retires the child directories here (RemoveTreeStep deletes them
// by handle on Unix and with os.RemoveAll on Windows).
type ChildDir struct {
	path string
	info os.FileInfo
}

func OpenChildDir(path string) (*ChildDir, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, errors.New("expected a plain directory")
	}
	return &ChildDir{path, info}, nil
}

func (d *ChildDir) Same() bool {
	info, err := os.Lstat(d.path)
	return err == nil && info.IsDir() && os.SameFile(d.info, info)
}

func (d *ChildDir) Identity() string { return "" }
func (d *ChildDir) Close() error     { return nil }
func (d *ChildDir) Remove(string)    {}

func (d *ChildDir) Listen(string) (*net.UnixListener, error) {
	return nil, errors.New("child socket binding unavailable on this platform")
}

func (d *ChildDir) Dial(context.Context, string) (net.Conn, error) {
	return nil, errors.New("checked child socket dial unavailable on this platform")
}

func (d *ChildDir) Watch(func()) *os.File { return nil }

// Sockets lists the names of the sockets in the directory.
func (d *ChildDir) Sockets() []string { return nil }
