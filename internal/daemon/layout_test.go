package daemon

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func TestListenRules(t *testing.T) {
	root := tmp(t)
	rt := filepath.Join(root, "r")
	if err := os.MkdirAll(filepath.Join(rt, "programs", "raw"), 0o700); err != nil {
		t.Fatal(err)
	}
	own := filepath.Join(rt, "programs", "raw")
	for _, tc := range []struct {
		listen string
		local  bool
		ok     bool
	}{
		// Under the program's own directory, nothing Warren serves or manages.
		{filepath.Join(own, "app.sock"), false, true},
		{filepath.Join(own, "sub", "app.sock"), false, true},
		{filepath.Join(own, "admission.sock"), true, false},
		{filepath.Join(own, "link.sock"), true, false},
		{filepath.Join(own, "service.sock"), true, false},
		{filepath.Join(own, "dial.sock"), true, false},
		{filepath.Join(own, "store.sock"), true, false},
		{filepath.Join(own, "to", "x@y.sock"), true, false},
		{filepath.Join(own, "i1", "in.sock"), true, false},
		{filepath.Join(own, "i42", "x.sock"), true, false},
		{filepath.Join(own, "ADMISSION.SOCK"), true, false},
		{filepath.Join(own, "secrets", "x"), true, false},
		// Outside the runtime directory: only an operator of this node.
		{"/run/user/1000/bus", true, true},
		{"/run/user/1000/bus", false, false},
		{"/var/run/docker.sock", false, false},
		// Inside the runtime directory but not the program's: never.
		{filepath.Join(rt, "control.sock"), true, false},
		{filepath.Join(rt, "programs", "other", "x.sock"), true, false},
	} {
		if err := checkListen(rt, "raw", tc.listen, tc.local); (err == nil) != tc.ok {
			t.Errorf("listen %s local=%v: %v, want ok=%v", tc.listen, tc.local, err, tc.ok)
		}
	}
	// A request's reason reaches the requester.
	spec := fmt.Sprintf(`{"program":"raw","inbound":"raw","listen":%q}`, "/var/run/docker.sock")
	o := object.Object{Kind: object.KindService, Metadata: object.Metadata{Name: "s"}, Spec: []byte(spec)}
	if r := refuseRemote(rt, o); !strings.Contains(r, "listen") {
		t.Errorf("a remote raw listen outside the program directory: %q", r)
	}
	if r := refuseRemote(rt, object.Object{Kind: object.KindProgram, Spec: []byte(`{}`)}); r != "" {
		t.Errorf("a Program: %q", r)
	}
}

func TestRuntimeDirMustBePrivate(t *testing.T) {
	root := tmp(t)
	run := func(rt string) error {
		d, err := Start(context.Background(), Config{StateDir: filepath.Join(root, "s"), RuntimeDir: rt, Log: quietLog()})
		if err == nil {
			d.Close()
		}
		return err
	}
	open := filepath.Join(root, "open")
	if err := os.Mkdir(open, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(open, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := run(open); err == nil || !strings.Contains(err.Error(), "runtime directory") {
		t.Errorf("a runtime directory open to others: %v", err)
	}
	real := filepath.Join(root, "real")
	if err := os.Mkdir(real, 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "link")
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	if err := run(link); err == nil || !strings.Contains(err.Error(), "runtime directory") {
		t.Errorf("a runtime directory that is a symlink: %v", err)
	}
	if err := run(filepath.Join(root, "fresh")); err != nil {
		t.Errorf("a fresh runtime directory: %v", err)
	}
	// The base above the mesh's directory (the /tmp/warren-<uid> fallback)
	// is checked too: one open to others, a symlink, or one owned by
	// another user is refused, and nothing is made in it.
	for name, base := range map[string]string{"open to others": open, "a symlink": link, "owned by root": "/tmp"} { // tmp:ok the point is a root owned directory
		mesh := filepath.Join(base, "m"+filepath.Base(root))
		if err := run(mesh); err == nil || !strings.Contains(err.Error(), "runtime directory") {
			t.Errorf("a runtime base %s: %v", name, err)
		}
		if _, err := os.Lstat(mesh); err == nil {
			os.RemoveAll(mesh)
			t.Errorf("the mesh directory was made in a base %s", name)
		}
	}
}

// Install refuses a runtime base it could not trust before it records
// anything.
func TestInstallRefusesSharedRuntimeBase(t *testing.T) {
	root := tmp(t)
	open := filepath.Join(root, "open")
	if err := os.Mkdir(open, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(open, 0o755); err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(root, "s")
	err := InstallSupervisor(context.Background(), InstallOptions{Mesh: "m", StateDir: state, RuntimeDir: filepath.Join(open, "m")})
	if err == nil || !strings.Contains(err.Error(), "runtime directory") {
		t.Fatalf("install under a runtime base open to others: %v", err)
	}
	if _, err := os.Lstat(state); err == nil {
		t.Error("install made the state directory before refusing")
	}
}

func TestStaleProgramDirsRemovedAtStart(t *testing.T) {
	root := tmp(t)
	rt := filepath.Join(root, "r")
	d := start(t, root)
	apply(t, d, man(object.KindExternalProgram, "kept", map[string]any{}))
	d.Close()
	ghost := filepath.Join(rt, "programs", "ghost")
	if err := os.MkdirAll(filepath.Join(ghost, "i1"), 0o700); err != nil {
		t.Fatal(err)
	}
	bare := filepath.Join(rt, "programs", "bare")
	if err := os.MkdirAll(bare, 0o700); err != nil {
		t.Fatal(err)
	}
	d2 := start(t, root)
	if exists(bare) {
		t.Error("the directory of a program that is gone survived the restart")
	}
	// ghost/i1 may be an instance still stopping under the supervisor:
	// it goes once the first status report has not listed it.
	if !exists(ghost) {
		t.Error("an instance directory went before the supervisor's first status report")
	}
	d2.instanceStatus(nil)
	testwait.For(t, "the gone program's directory to go", func() bool {
		if err := d2.reconcile(); err != nil {
			t.Fatal(err)
		}
		return !exists(ghost)
	})
	if !exists(filepath.Join(rt, "programs", "kept", "i1")) {
		t.Error("the directory of a program that is there was removed")
	}
}

func TestListenMustBeClean(t *testing.T) {
	root := tmp(t)
	rt := filepath.Join(root, "r")
	own := filepath.Join(rt, "programs", "raw")
	if err := os.MkdirAll(filepath.Join(own, "data"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(rt, "programs", "other"), 0o700); err != nil {
		t.Fatal(err)
	}
	// data is a link to another program's directory: "data/../" would then
	// mean something else than the text says.
	if err := os.RemoveAll(filepath.Join(own, "data")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(rt, "programs", "other"), filepath.Join(own, "data")); err != nil {
		t.Fatal(err)
	}
	for _, listen := range []string{
		filepath.Join(own, "data") + "/../raw/admission.sock",
		own + "/./x.sock",
		own + "//x.sock",
		own + "/x/../x.sock",
		own + "/x.sock/",
	} {
		if err := checkListen(rt, "raw", listen, true); err == nil {
			t.Errorf("listen %q passed", listen)
		}
	}
	// And the link itself leads out of the program directory.
	if err := checkListen(rt, "raw", filepath.Join(own, "data", "x.sock"), true); err == nil {
		t.Error("a link into another program's directory passed")
	}
}

func TestWindowsNameVariants(t *testing.T) {
	for name, want := range map[string]bool{
		"link.sock": false, "app.sock": false, "link.sock.": true, "link.sock ": true,
		"LINK~1.SOC": true, "link.sock:stream": true, "x": false, "": false,
	} {
		if got := fsutil.WindowsNameVariant(name); got != want {
			t.Errorf("%q: %v, want %v", name, got, want)
		}
	}
	for name, want := range map[string]bool{
		"link.sock": true, "LINK.SOCK.": true, "link.sock ": true, "i1": true, "link.sock2": false,
	} {
		if got := reservedEntryOn(name, true); got != want {
			t.Errorf("windows %q reserved: %v, want %v", name, got, want)
		}
	}
	if reservedEntryOn("link.sock.", false) {
		t.Error("elsewhere a trailing dot is another name")
	}
}

// A raw Service whose listen path is fine when committed, and whose data
// directory later becomes a link into another program's directory, is
// refused when a stream is delivered.
func TestRawListenResolvedAtDelivery(t *testing.T) {
	root := tmp(t)
	d := start(t, root)
	if err := d.node.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	d.joined()
	rt := filepath.Join(root, "r")
	listen := filepath.Join(rt, "programs", "raw", "data", "app.sock")
	apply(t, d, man(object.KindExternalProgram, "raw", map[string]any{}), man(object.KindExternalProgram, "other", map[string]any{}),
		service("raw", "raw", map[string]any{"inbound": "raw", "listen": listen, "allow": []string{"admin@laptop"}}))
	// The socket another program serves.
	other := filepath.Join(rt, "programs", "other", "app.sock")
	ln, err := net.Listen("unix", other)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() { _, _ = io.Copy(c, c); c.Close() }()
		}
	}()
	if err := os.Symlink(filepath.Join(rt, "programs", "other"), filepath.Join(rt, "programs", "raw", "data")); err != nil {
		t.Fatal(err)
	}
	adm := filepath.Join(rt, "admin", "to", "raw@laptop.sock")
	testwait.For(t, "operator socket", func() bool { return exists(adm) })
	c, err := net.Dial("unix", adm)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok safety-net deadline, scaled
	_, _ = c.Write([]byte("ping"))
	if b, _ := io.ReadAll(c); len(b) != 0 {
		t.Fatalf("the stream reached another program's socket through a link: %q", b)
	}
}
