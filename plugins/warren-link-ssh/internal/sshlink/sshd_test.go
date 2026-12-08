//go:build !windows

package sshlink

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/link/bootstrap"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// localSSHD is a throwaway OpenSSH server run as the current user on a
// loopback port, with its own host key, client key and known_hosts. Every
// session is forced into a private home under the test directory, so the
// user's real home and ~/.ssh are never used.
type localSSHD struct {
	dir, home, target, trace string
	port                     int
	cfg                      Config
}

func startSSHD(t *testing.T, permitOpen int) *localSSHD {
	t.Helper()
	if testing.Short() {
		t.Skip("starts a local sshd")
	}
	sshd := ""
	for _, p := range []string{"/usr/sbin/sshd", "/usr/local/sbin/sshd", "/opt/homebrew/sbin/sshd"} {
		if _, err := os.Stat(p); err == nil {
			sshd = p
			break
		}
	}
	sftp := ""
	for _, p := range []string{"/usr/libexec/openssh/sftp-server", "/usr/lib/openssh/sftp-server", "/usr/libexec/sftp-server", "/usr/lib/ssh/sftp-server"} {
		if _, err := os.Stat(p); err == nil {
			sftp = p
			break
		}
	}
	keygen, err := exec.LookPath("ssh-keygen")
	if sshd == "" || sftp == "" || err != nil {
		t.Skip("OpenSSH server, sftp-server or ssh-keygen not installed")
	}
	if _, err := exec.LookPath("ssh"); err != nil {
		t.Skip("no ssh client")
	}
	if _, err := exec.LookPath("scp"); err != nil {
		t.Skip("no scp client")
	}
	me, err := user.Current()
	if err != nil {
		t.Skip("no current user")
	}
	// sshd refuses long socket and key paths poorly; keep the tree short.
	dir, err := os.MkdirTemp("", "wsshd-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	s := &localSSHD{dir: dir, home: filepath.Join(dir, "home"), trace: filepath.Join(dir, "commands")}
	if err := os.Mkdir(s.home, 0700); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"host", "client", "other"} {
		if out, err := exec.Command(keygen, "-q", "-t", "ed25519", "-N", "", "-C", "throwaway", "-f", filepath.Join(dir, k)).CombinedOutput(); err != nil {
			t.Fatalf("ssh-keygen: %v %s", err, out)
		}
	}
	clientPub, _ := os.ReadFile(filepath.Join(dir, "client.pub"))
	writeTestFile(t, filepath.Join(dir, "authorized_keys"), string(clientPub), 0600)
	wrapper := fmt.Sprintf(`#!/bin/sh
cd %[1]q || exit 1
HOME=%[1]q; export HOME
printf '%%s\n' "$SSH_ORIGINAL_COMMAND" >> %[2]q
case "$SSH_ORIGINAL_COMMAND" in
 ""|sftp|internal-sftp|*sftp-server*) exec %[3]q -d %[1]q;;
esac
exec /bin/sh -c "$SSH_ORIGINAL_COMMAND"
`, s.home, s.trace, sftp)
	writeTestFile(t, filepath.Join(dir, "session.sh"), wrapper, 0700)

	for attempt := 0; ; attempt++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		s.port = ln.Addr().(*net.TCPAddr).Port
		_ = ln.Close()
		config := fmt.Sprintf(`ListenAddress 127.0.0.1:%d
HostKey %s
PidFile none
AuthorizedKeysFile %s
StrictModes no
UsePAM no
PasswordAuthentication no
KbdInteractiveAuthentication no
PermitRootLogin no
AllowAgentForwarding no
X11Forwarding no
PermitTTY no
AllowTcpForwarding local
PermitOpen 127.0.0.1:%d
ForceCommand %s
Subsystem sftp %s
`, s.port, filepath.Join(dir, "host"), filepath.Join(dir, "authorized_keys"), permitOpen, filepath.Join(dir, "session.sh"), sftp)
		writeTestFile(t, filepath.Join(dir, "sshd_config"), config, 0600)
		cmd := exec.Command(sshd, "-D", "-e", "-f", filepath.Join(dir, "sshd_config"))
		var logs bytes.Buffer
		cmd.Stdout, cmd.Stderr = &logs, &logs
		if err := cmd.Start(); err != nil {
			t.Skipf("sshd does not start: %v", err)
		}
		exited := make(chan struct{})
		go func() { _ = cmd.Wait(); close(exited) }()
		up := false
		testwait.For(t, "sshd to listen or exit", func() bool {
			c, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(s.port)), time.Second)
			if err == nil {
				_ = c.Close()
				up = true
				return true
			}
			select {
			case <-exited:
				return true
			default:
				return false
			}
		})
		if up {
			t.Cleanup(func() { _ = cmd.Process.Kill(); <-exited })
			break
		}
		_ = cmd.Process.Kill()
		<-exited
		if attempt == 2 {
			t.Skipf("sshd did not come up: %s", logs.String())
		}
	}
	hostPub, _ := os.ReadFile(filepath.Join(dir, "host.pub"))
	fields := strings.Fields(string(hostPub))
	writeTestFile(t, filepath.Join(dir, "known_hosts"), fmt.Sprintf("[127.0.0.1]:%d %s %s\n", s.port, fields[0], fields[1]), 0600)
	s.target = me.Username + "@127.0.0.1"
	s.cfg = Config{Port: s.port, KnownHosts: filepath.Join(dir, "known_hosts"), IdentityFile: filepath.Join(dir, "client")}
	// Only the throwaway identity may authenticate.
	t.Setenv("SSH_AUTH_SOCK", "")
	return s
}

func writeTestFile(t *testing.T, path, data string, mode os.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, []byte(data), mode); err != nil {
		t.Fatal(err)
	}
}

func TestLocalSSHDProbeRunAndDial(t *testing.T) {
	echo, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer echo.Close()
	go func() {
		for {
			c, err := echo.Accept()
			if err != nil {
				return
			}
			go func() { _, _ = io.Copy(c, c); _ = c.Close() }()
		}
	}()
	echoPort := echo.Addr().(*net.TCPAddr).Port
	s := startSSHD(t, echoPort)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	got, err := s.cfg.Probe(ctx, s.target)
	if err != nil {
		t.Fatal(err)
	}
	if want := runtime.GOOS + "/" + runtime.GOARCH; got != want {
		t.Fatalf("probe: %q, want %q", got, want)
	}

	// Run: two uploaded files, an argv with spaces and quotes, and a
	// secret that travels only on standard input.
	upload := t.TempDir()
	writeTestFile(t, filepath.Join(upload, "tool"), "#!/bin/sh\nprintf 'args:'; printf '[%s]' \"$@\"; printf '\\n'\nprintf 'stdin:%s\\n' \"$(cat)\"\nprintf 'data:%s\\n' \"$(cat data)\"\nls -l tool data | cut -c1-10\n", 0700)
	writeTestFile(t, filepath.Join(upload, "data"), "payload", 0600)
	secret := "wrn1.local-sshd-secret"
	req := bootstrap.Run{Target: s.target, StdinFile: "invite", Command: []string{"tool", "a b", "it's"},
		Files: []bootstrap.File{{Path: "tool", Mode: 0700}, {Path: "data", Mode: 0600}, {Path: "invite", Mode: 0600}}}
	var out bytes.Buffer
	if err := s.cfg.Run(ctx, req, upload, strings.NewReader(secret), &out); err != nil {
		t.Fatalf("run: %v\n%s", err, out.String())
	}
	text := out.String()
	for _, want := range []string{"args:[a b][it's]", "stdin:" + secret, "data:payload", "-rwx------", "-rw-------"} {
		if !strings.Contains(text, want) {
			t.Errorf("run output lacks %q:\n%s", want, text)
		}
	}
	commands, err := os.ReadFile(s.trace)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(commands), secret) {
		t.Fatal("the stdin secret reached a remote command line")
	}
	left, err := os.ReadDir(s.home)
	if err != nil {
		t.Fatal(err)
	}
	if len(left) != 0 {
		t.Fatalf("remote stage not removed: %v", left)
	}

	// A failing command reports failure and still removes its stage.
	req.Command = []string{"tool", "x"}
	writeTestFile(t, filepath.Join(upload, "tool"), "#!/bin/sh\nexit 3\n", 0700)
	if err := s.cfg.Run(ctx, req, upload, strings.NewReader(secret), io.Discard); err == nil {
		t.Fatal("failed remote command reported success")
	}
	if left, _ := os.ReadDir(s.home); len(left) != 0 {
		t.Fatalf("remote stage not removed after failure: %v", left)
	}

	// Dial: a stdio forward to the target's loopback port.
	dialer := s.cfg
	dialer.WarrenPort = echoPort
	conn, err := dialer.Dial(ctx, s.target)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.SetDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok safety-net connection deadline, scaled
	if _, err := io.WriteString(conn, "ping"); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4)
	if _, err := io.ReadFull(conn, buf); err != nil || string(buf) != "ping" {
		t.Fatalf("forwarded echo: %q %v", buf, err)
	}
	_ = conn.Close()

	// A port sshd does not permit fails at dial time.
	refused := s.cfg
	refused.WarrenPort = s.port
	if c, err := refused.Dial(ctx, s.target); err == nil {
		_ = c.Close()
		t.Fatal("dial through a forbidden forward succeeded")
	}
}

func TestLocalSSHDRefusesBadHostKeys(t *testing.T) {
	s := startSSHD(t, 1)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	otherPub, _ := os.ReadFile(filepath.Join(s.dir, "other.pub"))
	f := strings.Fields(string(otherPub))
	changed := filepath.Join(s.dir, "changed_known_hosts")
	writeTestFile(t, changed, fmt.Sprintf("[127.0.0.1]:%d %s %s\n", s.port, f[0], f[1]), 0600)
	empty := filepath.Join(s.dir, "empty_known_hosts")
	writeTestFile(t, empty, "", 0600)
	for name, file := range map[string]string{"changed": changed, "unknown": empty} {
		before, _ := os.ReadFile(file)
		c := s.cfg
		c.KnownHosts = file
		if _, err := c.Probe(ctx, s.target); err == nil {
			t.Errorf("%s host key: probe succeeded", name)
		}
		if conn, err := c.Dial(ctx, s.target); err == nil {
			_ = conn.Close()
			t.Errorf("%s host key: dial succeeded", name)
		}
		upload := t.TempDir()
		writeTestFile(t, filepath.Join(upload, "tool"), "#!/bin/sh\ntouch ran\n", 0700)
		req := bootstrap.Run{Target: s.target, Command: []string{"tool"}, Files: []bootstrap.File{{Path: "tool", Mode: 0700}}}
		if err := c.Run(ctx, req, upload, nil, io.Discard); err == nil {
			t.Errorf("%s host key: run succeeded", name)
		}
		after, _ := os.ReadFile(file)
		if !bytes.Equal(before, after) {
			t.Errorf("%s host key: known_hosts was modified (trust on first use)", name)
		}
	}
	if _, err := os.ReadFile(s.trace); err == nil {
		t.Fatal("a session ran against an unverified host")
	}
}
