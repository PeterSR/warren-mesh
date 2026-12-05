package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func write(t *testing.T, root, name, src string) {
	t.Helper()
	p := filepath.Join(root, name)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestLint(t *testing.T) {
	root := t.TempDir()
	write(t, root, "a/bad_test.go", `package a

import (
	"testing"
	"time"
)

func TestX(t *testing.T) {
	time.Sleep(time.Second)
	<-time.After(time.Second)
	_ = time.NewTimer(time.Second)
	_ = time.Tick(time.Second)
	_ = time.Now().Add(time.Second)
}
`)
	write(t, root, "a/ok_test.go", `package a

import (
	"testing"
	"time"
)

func TestX(t *testing.T) {
	time.Sleep(time.Second) // testwait:ok the fake must outlive the probe
	time.Sleep(time.Second) // testwait:ok
	time.Sleep(time.Second) // testwait:okay not it
	// testwait:ok on the line above does not count
	time.Sleep(time.Second)
	_ = "time.Sleep(1)" // a string
	// time.Sleep(1) in a comment
	_ = time.Now().Add(-time.Hour) // testwait:ok a fixed past instant
	_ = time.Now()
	_ = time.Duration(5)
}
`)
	write(t, root, "a/notest.go", "package a\n\nimport \"time\"\n\nfunc f() { time.Sleep(1) }\n")
	write(t, root, "a/testdata/x_test.go", "package a\n\nimport \"time\"\n\nfunc f() { time.Sleep(1) }\n")
	write(t, root, "internal/testwait/w_test.go", "package w\n\nimport \"time\"\n\nfunc f() { time.Sleep(1) }\n")
	write(t, root, "b/alias_test.go", "package b\n\nimport tm \"time\"\n\nfunc f() { tm.Sleep(1) }\n")
	write(t, root, "b/shadow_test.go", "package b\n\nimport \"time\"\n\nvar _ = time.Second\n\nfunc g() {\n\ttime := struct{ Sleep func(int) }{}\n\ttime.Sleep(1)\n}\n")

	got, err := lint(root)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"a/bad_test.go:9: time.Sleep(",
		"a/bad_test.go:10: time.After(",
		"a/bad_test.go:11: time.NewTimer(",
		"a/bad_test.go:12: time.Tick(",
		"a/bad_test.go:13: time.Now().Add(",
		"a/ok_test.go:10: time.Sleep(",
		"a/ok_test.go:11: time.Sleep(",
		"a/ok_test.go:13: time.Sleep(",
		"b/alias_test.go:5: time.Sleep(",
	}
	var norm []string
	for _, g := range got {
		g = strings.TrimPrefix(g, root+string(filepath.Separator))
		norm = append(norm, filepath.ToSlash(g))
	}
	// Alias calls are reported by their function, not the alias.
	if strings.Join(norm, "\n") != strings.Join(want, "\n") {
		t.Fatalf("got:\n%s\nwant:\n%s", strings.Join(norm, "\n"), strings.Join(want, "\n"))
	}
}

func TestProdLint(t *testing.T) {
	root := t.TempDir()
	write(t, root, "a/bad.go", `package a

import (
	"net"
	"os"
	"syscall"
)

func listen(p string) {
	net.Listen("unix", p)
	net.ListenUnix("unix", nil)
	var lc net.ListenConfig
	lc.Listen(nil, "unixpacket", p)
	net.Listen("tcp", ":1")
	syscall.Flock(1, 2)
}

func read(p string) {
	if _, err := os.Stat(p); err == nil {
		os.ReadFile(p)
		os.OpenFile(p, os.O_RDONLY, 0)
	}
	os.ReadFile("other")
}

func readOnly(p string) { os.ReadFile(p) }
`)
	write(t, root, "a/ok.go", `package a

import "net"

func listen(p string) {
	net.Listen("unix", p) // fsutil:ok a fake outside the core
	net.Listen("unix", p) // fsutil:ok
}
`)
	write(t, root, "internal/fsutil/raw.go", "package fsutil\n\nimport \"net\"\n\nfunc f() { net.Listen(\"unix\", \"x\") }\n")
	write(t, root, "scripts/x/raw.go", "package x\n\nimport \"net\"\n\nfunc f() { net.Listen(\"unix\", \"x\") }\n")
	got, err := lint(root)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"a/bad.go:10:", "a/bad.go:11:", "a/bad.go:13:", "a/bad.go:15:", "a/bad.go:20:", "a/bad.go:21:", "a/ok.go:7:"}
	if len(got) != len(want) {
		t.Fatalf("got:\n%s\nwant lines %v", strings.Join(got, "\n"), want)
	}
	for i, w := range want {
		if !strings.HasPrefix(strings.TrimPrefix(got[i], root+"/"), w) {
			t.Errorf("problem %d: %s, want line %s", i, got[i], w)
		}
	}
}

// The production lint finds a lock through an import alias or an fcntl
// record lock, a listener whose network is not a literal tcp or udp one, and
// a stat of a path that the function then opens.
func TestProdLintBypasses(t *testing.T) {
	root := t.TempDir()
	write(t, root, "b/bad.go", `package b

import (
	"net"
	"os"
	sys "syscall"

	xunix "golang.org/x/sys/unix"
)

const network = "unix"
const inet = "tcp4"

func locks() {
	sys.Flock(1, 2)
	sys.FcntlFlock(1, 2, nil)
	xunix.FcntlFlock(1, 2, nil)
	xunix.Flock(1, 2)
}

func listeners(p string, netw string) {
	n := "unix"
	net.Listen(n, p)
	net.Listen(netw, p)
	net.Listen(network, p)
	net.ListenPacket("unixgram", p)
	var lc net.ListenConfig
	lc.Listen(nil, netw, p)
	net.Listen(inet, ":1")
	net.Listen("udp6", ":1")
	lc.Listen(nil, "tcp", ":1")
}

func open(p string) {
	if _, err := os.Lstat(p); err == nil {
		os.Open(p)
	}
	os.Open("other")
}
`)
	write(t, root, "b/ok.go", `package b

import (
	"net"
	"time"
)

type fake struct{ unix func(int) }

func (fake) Flock() {}

func f(x fake) {
	x.Flock()
	_ = time.Second
	net.Dial("unix", "p")
}
`)
	got, err := lint(root)
	if err != nil {
		t.Fatal(err)
	}
	want := []int{15, 16, 17, 18, 23, 24, 25, 26, 28, 36}
	if len(got) != len(want) {
		t.Fatalf("got:\n%s\nwant lines %v", strings.Join(got, "\n"), want)
	}
	for i, w := range want {
		if !strings.Contains(got[i], fmt.Sprintf("b/bad.go:%d:", w)) {
			t.Errorf("problem %d: %s, want line %d", i, got[i], w)
		}
	}
}

// os.Chtimes is refused in production code outside internal/fsutil, unless
// the line says why.
func TestProdLintChtimes(t *testing.T) {
	root := t.TempDir()
	write(t, root, "c/bad.go", "package c\n\nimport (\n\t\"os\"\n\t\"time\"\n)\n\nfunc f(p string) {\n\tos.Chtimes(p, time.Time{}, time.Time{})\n}\n")
	write(t, root, "c/ok.go", "package c\n\nimport (\n\t\"os\"\n\t\"time\"\n)\n\nfunc f(p string) {\n\tos.Chtimes(p, time.Time{}, time.Time{}) // fsutil:ok a reason\n}\n")
	write(t, root, "internal/fsutil/ok.go", "package fsutil\n\nimport (\n\t\"os\"\n\t\"time\"\n)\n\nfunc f(p string) {\n\tos.Chtimes(p, time.Time{}, time.Time{})\n}\n")
	write(t, root, "c/bad_test.go", "package c\n\nimport (\n\t\"os\"\n\t\"time\"\n)\n\nfunc f(p string) {\n\tos.Chtimes(p, time.Time{}, time.Time{})\n}\n")
	got, err := lint(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || !strings.HasPrefix(strings.TrimPrefix(got[0], root+"/"), "c/bad.go:9:") {
		t.Fatalf("got %v, want only c/bad.go:9", got)
	}
}

// A descriptor is taken off a socket only inside internal/handover: ReadMsgUnix
// and the control message parsers are refused anywhere else in production
// code, test files aside.
func TestProdLintDescriptorTaking(t *testing.T) {
	root := t.TempDir()
	body := "package c\n\nimport (\n\t\"net\"\n\t\"syscall\"\n)\n\nfunc f(u *net.UnixConn, b []byte) {\n\tu.ReadMsgUnix(b, b)\n\tsyscall.ParseSocketControlMessage(b)\n\tsyscall.ParseUnixRights(nil)\n\tsyscall.Recvmsg(0, b, b, 0)\n}\n"
	write(t, root, "c/bad.go", body)
	write(t, root, "c/bad_test.go", body)
	write(t, root, "internal/handover/ok.go", body)
	got, err := lint(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 4 {
		t.Fatalf("got %v, want the 4 calls of c/bad.go only", got)
	}
	for i, line := range []int{10, 11, 12, 9} { // sorted as text
		if !strings.HasPrefix(strings.TrimPrefix(got[i], root+"/"), fmt.Sprintf("c/bad.go:%d:", line)) {
			t.Errorf("problem %d: %s, want line %d", i, got[i], line)
		}
	}
}

// RecvmsgBuffers takes descriptors too, and no fsutil:ok annotation lets any
// code outside internal/handover take one.
func TestProdLintDescriptorTakingIsNotSuppressible(t *testing.T) {
	root := t.TempDir()
	write(t, root, "c/bad.go", "package c\n\nimport \"golang.org/x/sys/unix\"\n\nfunc f(b []byte) {\n\tunix.RecvmsgBuffers(0, nil, nil, 0) // fsutil:ok a reason\n\tunix.Recvmsg(0, b, b, 0)            // fsutil:ok a reason\n}\n")
	got, err := lint(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || !strings.Contains(got[0], "c/bad.go:6:") || !strings.Contains(got[1], "c/bad.go:7:") {
		t.Fatalf("got %v, want lines 6 and 7 of c/bad.go", got)
	}
}

// Warren's own code dials a unix socket through fsutil.DialUnix, so the
// connection is read through the descriptor-closing reader.
func TestProdLintUnixDial(t *testing.T) {
	root := t.TempDir()
	body := "package c\n\nimport (\n\t\"context\"\n\t\"net\"\n)\n\nfunc f(ctx context.Context) {\n\tnet.Dial(\"unix\", \"p\")\n\t(&net.Dialer{}).DialContext(ctx, \"unix\", \"p\")\n\tnet.Dial(\"tcp\", \"p\")\n\tnet.Dial(\"unix\", \"p\") // fsutil:ok a reason\n\tnet.DialUnix(\"unix\", nil, nil)\n\t(&net.Dialer{}).Dial(\"unix\", \"p\")\n\tnet.FileConn(nil)\n}\n"
	write(t, root, "internal/c/bad.go", body)
	write(t, root, "sdk/c/bad.go", body)
	write(t, root, "cmd/warren-x/bad.go", body)
	write(t, root, "internal/fsutil/ok.go", body)
	write(t, root, "internal/handover/ok.go", strings.ReplaceAll(body, "net.FileConn(nil)", "_ = 0")+"\nfunc g() { net.FileConn(nil) }\n")
	write(t, root, "scripts/ok.go", body)
	got, err := lint(root)
	if err != nil {
		t.Fatal(err)
	}
	// Five flagged calls in each of internal/c, sdk/c and cmd/warren-x, and
	// in internal/handover the dials but not FileConn.
	if len(got) != 15+4 {
		t.Fatalf("got %v, want 5 calls in each of internal/c, sdk/c and cmd/warren-x, 4 in internal/handover", got)
	}
}

// In cmd/warren, JSON indented for the terminal and every direct print to
// stdout or stderr carry text another host may have chosen: each must go
// through the output helpers, be cleaned with internal/termsafe, or say why not.
func TestProdLintTerminalText(t *testing.T) {
	root := t.TempDir()
	body := "package main\n\nimport (\n\t\"encoding/json\"\n\t\"fmt\"\n\t\"io\"\n\t\"os\"\n)\n\nfunc f(v any, b []byte, r io.Reader) {\n" +
		"\tjson.MarshalIndent(v, \"\", \" \")%[1]s\n" +
		"\tos.Stdout.Write(b)%[1]s\n" +
		"\tfmt.Println(\"x\")%[1]s\n" +
		"\tfmt.Printf(\"x\")%[1]s\n" +
		"\tfmt.Fprintln(os.Stderr, \"x\")%[1]s\n" +
		"\tio.Copy(os.Stdout, r)%[1]s\n" +
		"\tfmt.Fprintf(io.Discard, \"fine\")\n}\n"
	write(t, root, "cmd/warren/bad.go", fmt.Sprintf(body, ""))
	write(t, root, "cmd/warren/ok.go", fmt.Sprintf(body, " // termsafe:ok by design"))
	write(t, root, "cmd/other/ok.go", fmt.Sprintf(body, ""))
	write(t, root, "cmd/warren/bad_test.go", fmt.Sprintf(body, ""))
	got, err := lint(root)
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for _, g := range got {
		if strings.Contains(g, "ok.go") || strings.Contains(g, "_test.go") || !strings.Contains(g, "cmd/warren/bad.go:") {
			t.Fatalf("unexpected finding %s in %v", g, got)
		}
		lines = append(lines, g[strings.Index(g, "bad.go:"):strings.Index(g, "bad.go:")+10])
	}
	// MarshalIndent, os.Stdout.Write, Println, Printf, os.Stderr, os.Stdout in io.Copy.
	for _, want := range []string{"bad.go:11:", "bad.go:12:", "bad.go:13:", "bad.go:14:", "bad.go:15:", "bad.go:16:"} {
		found := false
		for _, l := range lines {
			found = found || strings.HasPrefix(l, want)
		}
		if !found {
			t.Errorf("no finding at %s in %v", want, got)
		}
	}
	if len(got) != 6 {
		t.Errorf("got %d findings %v, want 6", len(got), got)
	}
}

func TestTmpLiteral(t *testing.T) {
	root := t.TempDir()
	write(t, root, "a/bad.go", "package a\n\nvar a = \"/tmp\"\nvar b = \"/tmp/x\"\nvar c = \"/tmpfs\"\nvar d = \"x/tmp\"\n")
	write(t, root, "a/ok_test.go", "package a\n\nvar a = \"/tmp\" // tmp:ok a path as data\nvar b = \"/tmp\" // tmp:ok\n")
	got, err := lint(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || !strings.Contains(got[0], "bad.go:3") || !strings.Contains(got[1], "bad.go:4") || !strings.Contains(got[2], "ok_test.go:4") {
		t.Fatalf("problems: %v", got)
	}
}
