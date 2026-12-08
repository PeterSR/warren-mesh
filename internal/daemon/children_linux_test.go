package daemon

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func TestChildDirectoryAndRetiredMount(t *testing.T) {
	d := start(t, tmp(t))
	if err := d.Node().Init("host"); err != nil {
		t.Fatal(err)
	}
	storeFixture(t, d, "Child")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	raw := filepath.Join(d.cfg.RuntimeDir, "programs", "echo", "raw.sock")
	apply(t, d, man(object.KindExternalProgram, "echo", map[string]any{}),
		service("echo", "echo", map[string]any{"inbound": "raw", "listen": raw, "allow": []string{"*@*"}}))
	ln, err := net.Listen("unix", raw)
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
			go func() {
				defer c.Close()
				line, err := bufio.NewReader(c).ReadString('\n')
				if err == nil {
					fmt.Fprint(c, "echo:"+line)
				}
			}()
		}
	}()
	storeClient := unixHTTP(filepath.Join(d.programDir("runner"), "store.sock"))
	defer storeClient.CloseIdleConnections()
	spec := `{"spec":{"reach":["echo@host"],"services":[{"name":"session","inbound":"raw"},{"name":"linked","inbound":"raw"}]}}`
	put := func(method string, code int) {
		t.Helper()
		var body io.Reader
		if method == "PUT" {
			body = strings.NewReader(spec)
		}
		req, err := http.NewRequestWithContext(ctx, method, "http://warren/v1/store/children/box", body)
		if err != nil {
			t.Fatal(err)
		}
		w, err := storeClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Body.Close()
		if b, err := io.ReadAll(w.Body); err != nil || w.StatusCode != code {
			t.Fatalf("%s child: %d %s %v", method, w.StatusCode, b, err)
		}
	}
	put("PUT", 200)
	v, err := d.committed(object.KindChild, "box")
	if err != nil || v.Object.Metadata.Annotations[object.AnnBy] != "local:runner" {
		t.Fatalf("Child attribution: %+v %v", v, err)
	}
	uid := v.Object.Metadata.UID
	dir := filepath.Join(d.cfg.RuntimeDir, "children", "box")
	old, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(raw, filepath.Join(dir, "serve", "linked.sock")); err != nil {
		t.Fatal(err)
	}
	run := startChildProcess(t, ctx, dir)
	testwait.For(t, "probed sandbox service", func() bool {
		e, ok := d.svc.Lookup("session@box.host")
		return ok && e.Up
	})
	if e, _ := d.svc.Lookup("linked@box.host"); e.Up {
		t.Fatal("symlinked child service came up")
	}
	if got := run("send"); got != "refused" {
		t.Fatalf("*@* admitted a child: %q", got)
	}
	apply(t, d, service("echo", "echo", map[string]any{
		"inbound": "raw", "listen": raw, "allow": []string{"-@box.host"},
	}))
	if got := run("send"); got != "echo:child" {
		t.Fatalf("child egress: %q", got)
	}
	socket := filepath.Join(d.cfg.RuntimeDir, "admin", "to", "session@box.host.sock")
	testwait.For(t, "socket to child service", func() bool { return exists(socket) })
	toChild, err := net.Dial("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	defer toChild.Close()
	_ = toChild.SetDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok safety-net deadline, scaled
	fmt.Fprintln(toChild, "hello")
	if line, err := bufio.NewReader(toChild).ReadString('\n'); err != nil || line != "child:hello\n" {
		t.Fatalf("child inbound: %q %v", line, err)
	}

	to, moved := filepath.Join(dir, "to"), filepath.Join(dir, "moved")
	if err := os.Rename(to, moved); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(d.cfg.RuntimeDir, "admin", "to")
	if err := os.Symlink(outside, to); err != nil {
		t.Fatal(err)
	}
	if got := run("moved"); got != "refused" {
		t.Fatalf("a listener on the replaced to/ still opened a stream: %q", got)
	}
	if _, err := os.Stat(filepath.Join(outside, "session@box.host.sock")); err != nil {
		t.Fatal("Warren followed the replacement and removed what it points to", err)
	}
	testwait.For(t, "to/ recreated for the running Child", func() bool {
		fi, err := os.Lstat(to)
		e, ok := d.svc.Lookup("session@box.host")
		return err == nil && fi.IsDir() && ok && e.Up
	})
	put("DELETE", 200)
	if exists(dir) {
		t.Fatal("retired sandbox is still attached")
	}
	if _, err := toChild.Read(make([]byte, 1)); err == nil {
		t.Fatal("deleting the child left an inbound stream open")
	} else if err, ok := err.(net.Error); ok && err.Timeout() {
		t.Fatal("deleting the child did not close the inbound stream")
	}
	put("PUT", 200)
	v, err = d.committed(object.KindChild, "box")
	if err != nil || v.Object.Metadata.UID == uid {
		t.Fatalf("recreated Child kept its uid: %+v %v", v, err)
	}
	fresh, err := os.Stat(dir)
	if err != nil || os.SameFile(old, fresh) || exists(filepath.Join(dir, "serve", "session.sock")) {
		t.Fatalf("retired Child's directory was reused: %v", err)
	}
	if got := run("moved"); got != "refused" {
		t.Fatalf("retired sandbox reached the new Child's listener: %q", got)
	}
}

func startChildProcess(t *testing.T, ctx context.Context, dir string) func(string) string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	args := []string{"-test.run=^TestChildProcess$"}
	path := exe
	var sandboxed bool
	if bwrap, err := exec.LookPath("bwrap"); err == nil {
		if exec.Command(bwrap, "--unshare-user", "--ro-bind", "/", "/", "/bin/true").Run() == nil {
			path, sandboxed = bwrap, true
			args = []string{"--die-with-parent", "--unshare-all", "--dev", "/dev", "--proc", "/proc"}
			for _, lib := range []string{"/usr", "/lib", "/lib64"} {
				if exists(lib) {
					args = append(args, "--ro-bind", lib, lib)
				}
			}
			args = append(args, "--ro-bind", exe, "/test", "--ro-bind", dir, "/sand",
				"--bind", filepath.Join(dir, "serve"), "/sand/serve", "--chdir", "/sand", "--", "/test", "-test.run=^TestChildProcess$")
		}
	}
	if sandboxed {
		t.Log("running the child in a bubblewrap mount namespace")
	}
	cmd := exec.CommandContext(ctx, path, args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), fmt.Sprintf("WARREN_CHILD_TEST=%t", sandboxed))
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	lines := make(chan string, 1)
	go func() {
		s := bufio.NewScanner(out)
		for s.Scan() {
			select {
			case lines <- s.Text():
			case <-ctx.Done():
				return
			}
		}
		close(lines)
	}()
	reply := func() string {
		t.Helper()
		s, ok := testwait.Recv(t, lines, "the sandbox to answer")
		if !ok {
			t.Fatal("sandbox exited unexpectedly")
		}
		return s
	}
	if msg := reply(); msg != "ready" {
		t.Fatalf("sandbox start: %s", msg)
	}
	return func(action string) string {
		t.Helper()
		if _, err := fmt.Fprintln(in, action); err != nil {
			t.Fatal(err)
		}
		return reply()
	}
}

func TestChildProcess(t *testing.T) {
	sandboxed, ok := os.LookupEnv("WARREN_CHILD_TEST")
	if !ok {
		return
	}
	if sandboxed == "true" {
		if f, err := os.Create("to/forbidden"); err == nil {
			f.Close()
			t.Fatal("sandbox to/ mount is writable")
		}
		if _, err := os.Stat("../control.sock"); !os.IsNotExist(err) {
			t.Fatal("sandbox can access the host control socket")
		}
	}
	ln, err := net.Listen("unix", "serve/session.sock")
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
			go func() {
				defer c.Close()
				s := bufio.NewScanner(c)
				for s.Scan() {
					fmt.Fprintln(c, "child:"+s.Text())
				}
			}()
		}
	}()
	fmt.Println("ready")
	s := bufio.NewScanner(os.Stdin)
	for s.Scan() {
		path := "to/echo@host.sock"
		if s.Text() == "moved" {
			path = "moved/echo@host.sock"
		}
		fmt.Println(childSend(path))
	}
}

func childSend(path string) string {
	c, err := net.DialTimeout("unix", path, time.Second)
	if err != nil {
		return "refused"
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok safety-net deadline, scaled
	if _, err := io.WriteString(c, "child\n"); err != nil {
		return "refused"
	}
	line, err := bufio.NewReader(c).ReadString('\n')
	if err != nil {
		return "refused"
	}
	return strings.TrimSpace(line)
}
