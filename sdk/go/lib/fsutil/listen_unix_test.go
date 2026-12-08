//go:build !windows

package fsutil

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/handover"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// sockDir is a temporary directory short enough for socket paths: macOS
// refuses them over 104 bytes, and t.TempDir's are longer there.
func sockDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "fs")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

func TestListenUnixAcceptsOnceThePathExists(t *testing.T) {
	dir := sockDir(t)
	refused := 0
	for i := 0; i < 300; i++ {
		p := filepath.Join(dir, fmt.Sprintf("s%d.sock", i))
		made := make(chan net.Listener, 1)
		go func() {
			ln, err := ListenUnix(p)
			if err != nil {
				t.Error(err)
			}
			made <- ln
		}()
		var early net.Listener
		gotEarly := false
	wait:
		for {
			if _, err := os.Lstat(p); err == nil {
				break
			}
			select {
			case early = <-made:
				// Listen returned before the path was seen: it failed, or
				// the path appeared just now.
				gotEarly = true
				if early == nil {
					t.Fatalf("listen %d failed", i)
				}
				break wait
			default:
			}
		}
		c, err := net.Dial("unix", p)
		if errors.Is(err, syscall.ECONNREFUSED) {
			refused++
		} else if err != nil {
			t.Fatal(err)
		} else {
			c.Close()
		}
		ln := early
		if !gotEarly {
			ln = <-made
		}
		if ln != nil {
			ln.Close()
		}
	}
	if refused > 0 {
		t.Fatalf("%d dials were refused after the socket file appeared", refused)
	}
}

func TestListenUnixReplacesAndRemoves(t *testing.T) {
	dir := sockDir(t)
	p := filepath.Join(dir, "a.sock")
	if err := os.WriteFile(p, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	ln, err := ListenUnix(p)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		if c, err := ln.Accept(); err == nil {
			c.Close()
		}
	}()
	c, err := net.Dial("unix", p)
	if err != nil {
		t.Fatal(err)
	}
	c.Close()
	if ents, _ := os.ReadDir(dir); len(ents) != 1 {
		t.Fatalf("entries %v, want only the socket", ents)
	}
	ln.Close()
	if _, err := os.Lstat(p); !os.IsNotExist(err) {
		t.Fatalf("socket left after Close: %v", err)
	}
}

// The cleaners find a leftover temporary socket by its name alone.
func TestPlacingSocketNames(t *testing.T) {
	for _, n := range []int{0, 2, 9, 40} {
		if name := tempSockName(n); !PlacingSocket(name) {
			t.Errorf("temporary name %q is not recognised", name)
		}
	}
	for _, name := range []string{"mine@laptop.sock", "a.sock", "x"} {
		if PlacingSocket(name) {
			t.Errorf("%q taken for a temporary name", name)
		}
	}
}

// A listener that was replaced by a newer one at the same path must not take
// the newer one's name away when it closes.
func TestListenUnixCloseLeavesAReplacementAlone(t *testing.T) {
	p := filepath.Join(sockDir(t), "a.sock")
	old, err := ListenUnix(p)
	if err != nil {
		t.Fatal(err)
	}
	newer, err := ListenUnix(p)
	if err != nil {
		t.Fatal(err)
	}
	defer newer.Close()
	old.Close()
	accepted := make(chan struct{})
	go func() {
		if c, err := newer.Accept(); err == nil {
			c.Close()
			close(accepted)
		}
	}()
	c, err := net.Dial("unix", p)
	if err != nil {
		t.Fatalf("the newer socket was unlinked by the older listener's Close: %v", err)
	}
	c.Close()
	testwait.Closed(t, accepted, "the newer listener to accept")
	newer.Close()
	if _, err := os.Lstat(p); !os.IsNotExist(err) {
		t.Fatalf("socket left after the owning listener closed: %v", err)
	}
}

// The mode is set before the name appears: a reader that sees the path never
// sees the mode the umask gave it.
func TestListenUnixModeIsSetBeforeThePathAppears(t *testing.T) {
	dir := sockDir(t)
	wrong := 0
	for i := 0; i < 200; i++ {
		p := filepath.Join(dir, fmt.Sprintf("m%d.sock", i))
		made := make(chan net.Listener, 1)
		go func() {
			ln, err := ListenUnixMode(p, 0o600)
			if err != nil {
				t.Error(err)
			}
			made <- ln
		}()
		deadline := time.Now().Add(testwait.Timeout()) // testwait:ok a tight poll is what catches the order
		for {
			fi, err := os.Lstat(p)
			if err == nil {
				if fi.Mode().Perm() != 0o600 {
					wrong++
				}
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("the socket never appeared")
			}
		}
		if ln := <-made; ln != nil {
			ln.Close()
		}
	}
	if wrong > 0 {
		t.Fatalf("%d sockets were seen with a mode other than 0600", wrong)
	}
}

// A connection from ListenUnix's listener and one from DialUnix both read
// through handover.Guard, and both still show the unix connection under it.
func TestUnixConnectionsAreGuarded(t *testing.T) {
	dir, err := os.MkdirTemp("", "fu")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	ln, err := ListenUnix(filepath.Join(dir, "s"))
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	c, err := DialUnix(context.Background(), nil, filepath.Join(dir, "s"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	a, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	for _, x := range []net.Conn{a, c} {
		if _, ok := handover.Unix(x); !ok {
			t.Fatalf("%T does not show a unix connection", x)
		}
		// Linux's kernel closes descriptors itself, so Guard is the identity
		// there; everywhere else a raw *net.UnixConn means the guard is missing.
		if _, raw := x.(*net.UnixConn); raw && runtime.GOOS != "linux" {
			t.Fatalf("%T is a raw unix connection: not read through handover.Guard", x)
		}
	}
	if _, err := io.WriteString(c, "hi"); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 2)
	if _, err := io.ReadFull(a, buf); err != nil || string(buf) != "hi" {
		t.Fatalf("read %q, %v", buf, err)
	}
}
