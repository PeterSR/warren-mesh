package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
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
	write(t, root, "sdk/go/testkit/testwait/w_test.go", "package w\n\nimport \"time\"\n\nfunc f() { time.Sleep(1) }\n")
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
	write(t, root, "sdk/go/lib/fsutil/raw.go", "package fsutil\n\nimport \"net\"\n\nfunc f() { net.Listen(\"unix\", \"x\") }\n")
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

// os.Chtimes is refused in production code outside sdk/go/lib/fsutil, unless
// the line says why.
func TestProdLintChtimes(t *testing.T) {
	root := t.TempDir()
	write(t, root, "c/bad.go", "package c\n\nimport (\n\t\"os\"\n\t\"time\"\n)\n\nfunc f(p string) {\n\tos.Chtimes(p, time.Time{}, time.Time{})\n}\n")
	write(t, root, "c/ok.go", "package c\n\nimport (\n\t\"os\"\n\t\"time\"\n)\n\nfunc f(p string) {\n\tos.Chtimes(p, time.Time{}, time.Time{}) // fsutil:ok a reason\n}\n")
	write(t, root, "sdk/go/lib/fsutil/ok.go", "package fsutil\n\nimport (\n\t\"os\"\n\t\"time\"\n)\n\nfunc f(p string) {\n\tos.Chtimes(p, time.Time{}, time.Time{})\n}\n")
	write(t, root, "c/bad_test.go", "package c\n\nimport (\n\t\"os\"\n\t\"time\"\n)\n\nfunc f(p string) {\n\tos.Chtimes(p, time.Time{}, time.Time{})\n}\n")
	got, err := lint(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || !strings.HasPrefix(strings.TrimPrefix(got[0], root+"/"), "c/bad.go:9:") {
		t.Fatalf("got %v, want only c/bad.go:9", got)
	}
}

// A descriptor is taken off a socket only inside sdk/go/lib/handover: ReadMsgUnix
// and the control message parsers are refused anywhere else in production
// code, test files aside.
func TestProdLintDescriptorTaking(t *testing.T) {
	root := t.TempDir()
	body := "package c\n\nimport (\n\t\"net\"\n\t\"syscall\"\n)\n\nfunc f(u *net.UnixConn, b []byte) {\n\tu.ReadMsgUnix(b, b)\n\tsyscall.ParseSocketControlMessage(b)\n\tsyscall.ParseUnixRights(nil)\n\tsyscall.Recvmsg(0, b, b, 0)\n}\n"
	write(t, root, "c/bad.go", body)
	write(t, root, "c/bad_test.go", body)
	write(t, root, "sdk/go/lib/handover/ok.go", body)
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
// code outside sdk/go/lib/handover take one.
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
	write(t, root, "sdk/go/c/bad.go", body)
	write(t, root, "cmd/warren-x/bad.go", body)
	write(t, root, "sdk/go/lib/fsutil/ok.go", body)
	write(t, root, "sdk/go/lib/handover/ok.go", strings.ReplaceAll(body, "net.FileConn(nil)", "_ = 0")+"\nfunc g() { net.FileConn(nil) }\n")
	write(t, root, "scripts/ok.go", body)
	got, err := lint(root)
	if err != nil {
		t.Fatal(err)
	}
	// Five flagged calls in each of internal/c, sdk/go/c and cmd/warren-x, and
	// in sdk/go/lib/handover the dials but not FileConn.
	if len(got) != 15+4 {
		t.Fatalf("got %v, want 5 calls in each of internal/c, sdk/go/c and cmd/warren-x, 4 in sdk/go/lib/handover", got)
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
	// The JSON and YAML of an API response belong to the output layer
	// (TestProdLintOutputLayer), whatever the annotation says.
	write(t, root, "cmd/warren/ok.go", fmt.Sprintf(strings.Replace(body, "\tjson.MarshalIndent(v, \"\", \" \")%[1]s\n", "", 1), " // termsafe:ok by design"))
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

// JSON and YAML of an API response are written by cmd/warren/render.go only.
func TestProdLintOutputLayer(t *testing.T) {
	body := "package main\n\nimport (\n\t\"encoding/json\"\n\t\"go.yaml.in/yaml/v3\"\n)\n\nfunc f(v any) {\n" +
		"\tjson.MarshalIndent(v, \"\", \" \") // termsafe:ok not enough\n" +
		"\tyaml.Marshal(v)\n" +
		"\t_ = renderJSON(v)\n" +
		"\t_, _ = toYAML(nil)\n}\n"
	got := lintRoot(t, map[string]string{
		"cmd/warren/bad.go":    body,
		"cmd/warren/render.go": strings.ReplaceAll(body, "yaml.Marshal(v)", "_ = 0"),
		"cmd/other/ok.go":      body,
	})
	for _, g := range got {
		if !strings.Contains(g, "cmd/warren/bad.go:") || !strings.Contains(g, "outside render.go") {
			t.Fatalf("unexpected finding %q in %v", g, got)
		}
	}
	if len(got) != 4 {
		t.Fatalf("got %v, want one finding for each of the four calls in bad.go and none in render.go", got)
	}
}

// A command that calls the control API itself (client.do or client.call) is
// flagged unless it says why, so output cannot bypass the views.
func TestProdLintOutputCalls(t *testing.T) {
	body := "package main\n\ntype client struct{}\n\nfunc (c *client) do()   {}\nfunc (c *client) call() {}\nfunc (c *client) open() {}\n\nfunc f(c *client) {\n" +
		"\tc.do()%[1]s\n\tc.call()%[1]s\n\tg := c.call%[1]s\n\t_ = g\n\tc.open()%[1]s\n}\n"
	got := lintRoot(t, map[string]string{
		"cmd/warren/bad.go":    fmt.Sprintf(body, ""),
		"cmd/warren/ok.go":     fmt.Sprintf(body, " // output:ok shows none of it"),
		"cmd/warren/render.go": fmt.Sprintf(body, ""),
		"cmd/other/bad.go":     fmt.Sprintf(body, ""),
	})
	// c.do, c.call, the method value c.call and c.open, in bad.go only.
	if len(got) != 4 {
		t.Fatalf("got %v", got)
	}
	for i, line := range []string{"10", "11", "12", "14"} {
		if !strings.Contains(got[i], "cmd/warren/bad.go:"+line+":") {
			t.Errorf("finding %d: %v", i, got[i])
		}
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

func lintRoot(t *testing.T, files map[string]string) []string {
	t.Helper()
	root := t.TempDir()
	for name, src := range files {
		write(t, root, name, src)
	}
	got, err := lint(root)
	if err != nil {
		t.Fatal(err)
	}
	for i, g := range got {
		got[i] = strings.TrimPrefix(g, root+"/")
	}
	return got
}

// A test's t must not leave the test goroutine, except for the methods that
// only record. Every case below names the line the rule must flag, or none.
func TestTestgo(t *testing.T) {
	const head = "package a\n\nimport (\n\t\"testing\"\n\n\t\"example.com/testwait\"\n)\n\n"
	cases := []struct {
		name string
		body string
		want []string // lines, in the file
	}{
		{"capture in a closure", "func TestX(t *testing.T) {\n\tgo func() {\n\t\tt.Fatal(1)\n\t}()\n}\n", []string{"11"}},
		{"passed to a helper", "func TestX(t *testing.T) {\n\tch := make(chan int)\n\tgo func() {\n\t\ttestwait.Recv(t, ch, \"x\")\n\t}()\n}\n", []string{"12"}},
		{"passed as an argument to go", "func TestX(t *testing.T) {\n\tgo helper(t)\n}\n\nfunc helper(t *testing.T) {}\n", []string{"10"}},
		{"recording methods are allowed", "func TestX(t *testing.T) {\n\tgo func() {\n\t\tt.Error(1)\n\t\tt.Errorf(\"x\")\n\t\tt.Log(1)\n\t\tt.Logf(\"x\")\n\t\t_ = t.Name()\n\t\tt.Helper()\n\t}()\n}\n", nil},
		{"benchmark and TB", "func BenchmarkX(b *testing.B) {\n\tgo func() { b.Fatal(1) }()\n}\n\nfunc helper(tb testing.TB) {\n\tgo func() { tb.Skip() }()\n}\n", []string{"10", "14"}},
		{"a subtest's own t inside the goroutine", "func TestX(t *testing.T) {\n\tgo func() {\n\t\tt.Run(\"sub\", func(t *testing.T) { t.Fatal(1) })\n\t}()\n}\n", []string{"11"}},
		{"a parameter the go statement declares", "func TestX(t *testing.T) {\n\tgo func(t *testing.T) { t.Fatal(1) }(nil)\n}\n", nil},
		{"a local variable named t", "func TestX(t *testing.T) {\n\tgo func() {\n\t\tt := 5\n\t\t_ = t\n\t}()\n}\n", nil},
		{"another type called T", "func f(t *other.T) {\n\tgo func() { t.Fatal(1) }()\n}\n", nil},
		{"the test goroutine itself", "func TestX(t *testing.T) {\n\tt.Fatal(1)\n\ttestwait.For(t, \"x\", nil)\n}\n", nil},
		{"an alias of t", "func TestX(t *testing.T) {\n\ttt := t\n\tgo func() {\n\t\ttt.Fatal(1)\n\t}()\n}\n", []string{"12"}},
		{"an alias by var, of an alias", "func TestX(t *testing.T) {\n\ttt := t\n\tvar t3 = tt\n\tgo func() {\n\t\tt3.Fatal(1)\n\t}()\n}\n", []string{"13"}},
		{"an alias of something else", "func TestX(t *testing.T) {\n\ttt := 5\n\tgo func() {\n\t\t_ = tt\n\t}()\n}\n", nil},
		{"a closure defined outside and started with go", "func TestX(t *testing.T) {\n\tf := func() {\n\t\tt.Fatal(1)\n\t}\n\tgo f()\n}\n", []string{"11"}},
		{"a closure that is never started", "func TestX(t *testing.T) {\n\tf := func() {\n\t\tt.Fatal(1)\n\t}\n\tf()\n}\n", nil},
		{"a function literal passed to WaitGroup.Go", "func TestX(t *testing.T) {\n\tvar wg sync.WaitGroup\n\twg.Go(func() {\n\t\tt.Fatal(1)\n\t})\n}\n", []string{"12"}},
		{"a function literal passed to errgroup Go", "func TestX(t *testing.T) {\n\tvar g errgroup.Group\n\tg.Go(func() error {\n\t\tt.Fatal(1)\n\t\treturn nil\n\t})\n}\n", []string{"12"}},
		{"a closure started by Go", "func TestX(t *testing.T) {\n\tvar wg sync.WaitGroup\n\tf := func() { t.Fatal(1) }\n\twg.Go(f)\n}\n", []string{"11"}},
		{"Go with recording methods only", "func TestX(t *testing.T) {\n\tvar wg sync.WaitGroup\n\twg.Go(func() { t.Error(1) })\n}\n", nil},
		{"a closure defined outside and called inside a goroutine", "func TestX(t *testing.T) {\n\tf := func() {\n\t\tt.Fatal(1)\n\t}\n\tgo func() {\n\t\tf()\n\t}()\n}\n", []string{"11"}},
		{"a closure called inside a goroutine, through another closure", "func TestX(t *testing.T) {\n\tf := func() { t.Fatal(1) }\n\tg := func() { f() }\n\tgo func() { g() }()\n}\n", []string{"10"}},
		{"a closure called on the test goroutine only", "func TestX(t *testing.T) {\n\tf := func() { t.Fatal(1) }\n\tgo func() { _ = 1 }()\n\tf()\n}\n", nil},
		{"testing.TB(t) in a goroutine", "func TestX(t *testing.T) {\n\tgo func() {\n\t\ttesting.TB(t).Fatal(1)\n\t}()\n}\n", []string{"11"}},
		{"testing.TB(t) as an alias", "func TestX(t *testing.T) {\n\ttb := testing.TB(t)\n\tgo func() {\n\t\ttb.Fatal(1)\n\t}()\n}\n", []string{"12"}},
		{"a parenthesised conversion as an alias", "func TestX(t *testing.T) {\n\tvar tb = (testing.TB)(t)\n\tgo func() {\n\t\ttb.Fatal(1)\n\t}()\n}\n", []string{"12"}},
		{"testing.TB(t) with a recording method", "func TestX(t *testing.T) {\n\tgo func() {\n\t\ttesting.TB(t).Log(1)\n\t}()\n}\n", nil},
		{"annotated", "func TestX(t *testing.T) {\n\tgo func() {\n\t\tt.Fatal(1) // testwait:ok the test waits for this goroutine before it returns\n\t}()\n}\n", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := lintRoot(t, map[string]string{"a/x_test.go": head + tc.body})
			var lines []string
			for _, g := range got {
				if !strings.Contains(g, "another goroutine") {
					t.Fatalf("unexpected problem %q", g)
				}
				// "a/x_test.go:11: ..." with the testgo baseline absent
				lines = append(lines, strings.Split(g, ":")[1])
			}
			if strings.Join(lines, ",") != strings.Join(tc.want, ",") {
				t.Fatalf("flagged lines %v, want %v (%q)", lines, tc.want, got)
			}
		})
	}
	// Only test files are checked: production code has no t.
	if got := lintRoot(t, map[string]string{"a/x.go": head + "func f(t *testing.T) { go func() { t.Fatal(1) }() }\n"}); len(got) != 0 {
		t.Fatalf("a non-test file was checked: %v", got)
	}
}

func TestBaseline(t *testing.T) {
	const src = "package a\n\nimport \"testing\"\n\nfunc TestX(t *testing.T) {\n\tgo func() { t.Fatal(1) }()\n\tgo func() { t.Fatal(2) }()\n}\n\nfunc TestY(t *testing.T) {\n\tgo func() { t.Fatal(1) }()\n}\n"
	file := func(base string) map[string]string {
		return map[string]string{"a/x_test.go": src, baselineFile: base}
	}
	exact := "# comment\n\ntestgo a/x_test.go TestX 2\ntestgo a/x_test.go TestY 1\n"
	cases := []struct {
		name string
		base string
		want []string // one per problem, in order: substrings it contains, joined by ;
	}{
		{"exactly the baseline is green", exact, nil},
		{"a site that is not listed is new", "testgo a/x_test.go TestX 2\n", []string{"a/x_test.go:11:;TestY is not in the baseline"}},
		{"more than the count fails, and shows every site of the function", "testgo a/x_test.go TestX 1\ntestgo a/x_test.go TestY 1\n", []string{"a/x_test.go:6:;the baseline allows 1", "a/x_test.go:7:;the baseline allows 1"}},
		{"fewer than the count is stale", "testgo a/x_test.go TestX 3\ntestgo a/x_test.go TestY 1\n", []string{"stale;has 2, the baseline says 3"}},
		{"a line that no longer occurs is stale", exact + "testgo a/gone_test.go TestZ 1\n", []string{"stale;a/gone_test.go"}},
		{"no baseline at all", "", []string{"a/x_test.go:6:", "a/x_test.go:7:", "a/x_test.go:11:"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			for name, s := range file(tc.base) {
				write(t, root, name, s)
			}
			if tc.base == "" {
				_ = os.Remove(filepath.Join(root, baselineFile))
			}
			got, err := lint(root)
			if err != nil {
				t.Fatal(err)
			}
			for i, g := range got {
				got[i] = strings.TrimPrefix(g, root+"/")
			}
			if len(got) != len(tc.want) {
				t.Fatalf("got %d problems:\n%s\nwant %v", len(got), strings.Join(got, "\n"), tc.want)
			}
			for i, w := range tc.want {
				for _, part := range strings.Split(w, ";") {
					if !strings.Contains(got[i], part) {
						t.Errorf("problem %d: %q, want it to contain %q", i, got[i], part)
					}
				}
			}
		})
	}
	t.Run("print-baseline reads back as green", func(t *testing.T) {
		root := t.TempDir()
		write(t, root, "a/x_test.go", src)
		found, err := scan(root)
		if err != nil {
			t.Fatal(err)
		}
		if got := formatBaseline(found); got != "testgo a/x_test.go TestX 2\ntestgo a/x_test.go TestY 1\n" {
			t.Fatalf("printed:\n%s", got)
		}
		write(t, root, baselineFile, formatBaseline(found))
		if got, err := lint(root); err != nil || len(got) != 0 {
			t.Fatalf("the printed baseline does not allow what it was printed from: %v %v", got, err)
		}
	})
	for _, bad := range []string{"testgo a/x_test.go TestX\n", "testgo a/x_test.go TestX 0\n", "testgo a/x_test.go TestX two\n", "nosuch a/x_test.go TestX 1\n", "testgo a/x_test.go TestX 1\ntestgo a/x_test.go TestX 1\n"} {
		root := t.TempDir()
		write(t, root, baselineFile, bad)
		if _, err := lint(root); err == nil {
			t.Errorf("baseline %q was accepted", bad)
		}
	}
}

// A rule that has the baseline's sites listed must still have a line in it:
// once the last site is gone, the rule leaves baselinedRules, so that an
// emptied rule cannot be refilled by adding a line to the file.
func TestEveryBaselinedRuleHasALine(t *testing.T) {
	base, err := readBaseline(filepath.Join("..", "..", baselineFile))
	if err != nil {
		t.Fatal(err)
	}
	has := map[string]bool{}
	for s := range base {
		has[s.rule] = true
	}
	for rule := range baselinedRules {
		if !has[rule] {
			t.Errorf("rule %s is in baselinedRules but %s has no line for it: remove the rule from baselinedRules", rule, baselineFile)
		}
	}
}

// A baseline that an older revision wrote may have lines of a rule that has
// since left the baseline (every site fixed): comparing with it must not fail
// on them, and what the rule still has is not growth.
func TestBaselineSinceSkipsRetiredRules(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("no git")
	}
	root := t.TempDir()
	git := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", root, "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false", "-c", "tag.gpgsign=false"}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	git("init", "-q")
	write(t, root, baselineFile, "gone a/x.go F 2\ntestgo a/y_test.go TestY 1\n")
	git("add", ".")
	git("commit", "-q", "-m", "baseline with a rule that later retires")
	git("tag", "old")
	write(t, root, baselineFile, "testgo a/y_test.go TestY 1\n")
	got, err := baselineGrew(root, "old")
	if err != nil {
		t.Fatalf("a retired rule's lines in the old file: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("grew: %v", got)
	}
	write(t, root, baselineFile, "testgo a/y_test.go TestY 2\n")
	if got, err := baselineGrew(root, "old"); err != nil || len(got) != 1 {
		t.Fatalf("growth of a live rule next to a retired one: %v, %v", got, err)
	}
}

func TestBaselineSince(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("no git")
	}
	// Every rule that had a baseline is retired. A rule that starts from a
	// baseline is how the next one will arrive, so the test makes embed one for
	// its duration, as a stand-in.
	baselinedRules["embed"] = true
	t.Cleanup(func() { delete(baselinedRules, "embed") })
	root := t.TempDir()
	git := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", root, "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false", "-c", "tag.gpgsign=false"}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	git("init", "-q")
	git("commit", "-q", "--allow-empty", "-m", "no baseline yet")
	git("tag", "empty")
	write(t, root, baselineFile, "testgo a/x_test.go TestX 2\ntestgo a/y_test.go TestY 1\n")
	git("add", ".")
	git("commit", "-q", "-m", "baseline")
	git("tag", "base")

	check := func(rev string) []string {
		t.Helper()
		got, err := baselineGrew(root, rev)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got := check("base"); len(got) != 0 {
		t.Fatalf("an unchanged baseline grew: %v", got)
	}
	// A rename moves a line and keeps the total, and still is a new site.
	write(t, root, baselineFile, "testgo a/x_test.go TestRenamed 2\ntestgo a/z_test.go TestY 1\n")
	if got := check("base"); len(got) != 2 || !strings.Contains(got[0], "testgo a/x_test.go TestRenamed is new") {
		t.Fatalf("a renamed site: %v", got)
	}
	// A swap (one function down, another up, same total) is growth too.
	write(t, root, baselineFile, "testgo a/x_test.go TestX 1\ntestgo a/y_test.go TestY 2\n")
	if got := check("base"); len(got) != 1 || !strings.Contains(got[0], "testgo a/y_test.go TestY has 2, it had 1") {
		t.Fatalf("a swap: %v", got)
	}
	// Shrinking is the point.
	write(t, root, baselineFile, "testgo a/x_test.go TestX 1\n")
	if got := check("base"); len(got) != 0 {
		t.Fatalf("a smaller baseline grew: %v", got)
	}
	// A higher count, and a new line, are growth.
	write(t, root, baselineFile, "testgo a/x_test.go TestX 3\ntestgo a/y_test.go TestY 1\n")
	if got := check("base"); len(got) != 1 || !strings.Contains(got[0], "has 3, it had 2") {
		t.Fatalf("a raised count: %v", got)
	}
	write(t, root, baselineFile, "testgo a/x_test.go TestX 2\ntestgo a/y_test.go TestY 1\ntestgo a/w_test.go TestW 1\n")
	if got := check("base"); len(got) != 1 {
		t.Fatalf("a new line: %v", got)
	}
	// A lint-baseline trailer on a commit since the base waives the growth of
	// the sites it names, and of no other. Growth at x_test.go TestX and
	// y_test.go TestY and a new w_test.go TestW is what the baseline has now.
	write(t, root, baselineFile, "testgo a/x_test.go TestX 3\ntestgo a/y_test.go TestY 2\ntestgo a/w_test.go TestW 1\n")
	git("commit", "-q", "--allow-empty", "-m", "rename TestX to TestW\n\nlint-baseline: testgo a/w_test.go:TestW a/x_test.go:TestX -- TestX was renamed")
	if got := check("base"); len(got) != 1 || !strings.Contains(got[0], "a/y_test.go TestY has 2") {
		t.Fatalf("a trailer must waive only the sites it names, got: %v", got)
	}
	git("commit", "-q", "--allow-empty", "-m", "and y\n\nlint-baseline: testgo a/y_test.go:TestY")
	if got := check("base"); len(got) != 0 {
		t.Fatalf("growth at every site a trailer names: %v", got)
	}
	git("reset", "-q", "--hard", "base")
	write(t, root, baselineFile, "testgo a/x_test.go TestX 2\ntestgo a/y_test.go TestY 1\ntestgo a/w_test.go TestW 1\n")
	// A trailer for another baselined rule, or for the same rule at other
	// sites, waives nothing (one for a rule with no baseline is refused, below).
	for _, trailer := range []string{
		"lint-baseline: embed a/w_test.go:TestW",
		"lint-baseline: testgo a/w_test.go:TestOther",
		"lint-baseline: testgo a/other_test.go:TestW",
	} {
		git("commit", "-q", "--allow-empty", "-m", "a change\n\n"+trailer)
		if got := check("base"); len(got) != 1 {
			t.Fatalf("%q waived growth at another site: %v", trailer, got)
		}
		git("reset", "-q", "--hard", "base")
		write(t, root, baselineFile, "testgo a/x_test.go TestX 2\ntestgo a/y_test.go TestY 1\ntestgo a/w_test.go TestW 1\n")
	}
	// A trailer that does not say what it waives is a problem of its own,
	// and waives nothing; one in the body is not a trailer at all.
	for _, trailer := range []string{"lint-baseline:", "lint-baseline: TestW was renamed", "lint-baseline: testgo", "lint-baseline: nosuchrule a/w_test.go:TestW"} {
		git("commit", "-q", "--allow-empty", "-m", "a change\n\n"+trailer)
		want := 2 // the growth, and the trailer
		if trailer == "lint-baseline:" {
			want = 1 // an empty trailer is not one
		}
		if got := check("base"); len(got) != want {
			t.Fatalf("%q: %v", trailer, got)
		}
		git("reset", "-q", "--hard", "base")
		write(t, root, baselineFile, "testgo a/x_test.go TestX 2\ntestgo a/y_test.go TestY 1\ntestgo a/w_test.go TestW 1\n")
	}
	git("commit", "-q", "--allow-empty", "-m", "a change\n\nlint-baseline: testgo a/w_test.go:TestW not a trailer, no blank line before\nbut text after")
	if got := check("base"); len(got) != 1 {
		t.Fatalf("lint-baseline text outside the trailer block waived growth: %v", got)
	}
	git("reset", "-q", "--hard", "base")
	// A rule that the old baseline had no line of is a new rule, and brings its baseline.
	write(t, root, baselineFile, "testgo a/x_test.go TestX 2\ntestgo a/y_test.go TestY 1\nembed a/x.go f 7\n")
	if got := check("base"); len(got) != 0 {
		t.Fatalf("the first baseline of a new rule was refused: %v", got)
	}
	// But every site of it that there is must be in the file, even with a trailer.
	write(t, root, "internal/zz/c.go", "package a\n\nimport \"net\"\n\ntype F struct{ net.Conn }\n\ntype G struct{ net.Conn }\n")
	write(t, root, baselineFile, "testgo a/x_test.go TestX 2\ntestgo a/y_test.go TestY 1\nembed internal/zz/c.go F 1\n")
	if got := check("base"); len(got) != 1 || !strings.Contains(got[0], "every one of its sites must be listed") || !strings.Contains(got[0], "embed internal/zz/c.go G") {
		t.Fatalf("a new rule with a site missing from its baseline: %v", got)
	}
	git("commit", "-q", "--allow-empty", "-m", "x\n\nlint-baseline: embed internal/zz/c.go:G")
	if got := check("base"); len(got) != 1 {
		t.Fatalf("a trailer waived the completeness of a new rule: %v", got)
	}
	write(t, root, baselineFile, "testgo a/x_test.go TestX 2\ntestgo a/y_test.go TestY 1\nembed internal/zz/c.go F 1\nembed internal/zz/c.go G 1\n")
	if got := check("base"); len(got) != 0 {
		t.Fatalf("a new rule with every site listed: %v", got)
	}
	// A revision with no baseline has nothing to compare with; an unknown one is an error.
	if got := check("empty"); len(got) != 0 {
		t.Fatalf("grew against a revision without a baseline: %v", got)
	}
	if _, err := baselineGrew(root, "nosuchrev"); err == nil {
		t.Fatal("an unknown revision was accepted")
	}
}

const connSource = `package x

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	nh "net/http"
	n "net"
	"os"
	"time"

	"example.com/warren/@OWN@"
	"example.com/warren/sdk/go/lib/joined"
)

func deadlines(c net.Conn) {
	_ = c.SetDeadline(time.Time{})
	_ = c.SetReadDeadline(time.Time{})
	_ = c.SetWriteDeadline(time.Time{})
	_ = c.SetDeadline(time.Time{}) // own:ok a reason
	_ = c.SetDeadline(time.Time{}) // own:ok
}

func controllers(w http.ResponseWriter, c net.Conn) {
	_ = http.NewResponseController(w).SetWriteDeadline(time.Time{})
	_ = nh.NewResponseController(w).SetReadDeadline(time.Time{})
	rc := http.NewResponseController(w)
	_ = rc.SetReadDeadline(time.Time{})
	rc2, err := http.NewResponseController(w), error(nil)
	_, _ = rc2, err
	var rc3 = http.NewResponseController(w)
	_ = rc3.SetDeadline(time.Time{})
	// The name is not what is exempt: a controller is.
	rc = nil
	other := c
	_ = other.SetDeadline(time.Time{})
}

// Files and listeners have a SetDeadline of their own and are not connections.
func notConnections(f *os.File, l *net.TCPListener, any net.Listener, path string, u *net.UDPConn) {
	_ = u.SetReadDeadline(time.Time{})
	pc, _ := net.ListenUDP("udp", nil)
	_ = pc.SetDeadline(time.Time{})
	_ = f.SetDeadline(time.Time{})
	_ = f.SetReadDeadline(time.Time{})
	g, _ := os.Open(path)
	_ = g.SetWriteDeadline(time.Time{})
	var h, _ = os.Create(path)
	_ = h.SetDeadline(time.Time{})
	_ = l.SetDeadline(time.Time{})
	_ = any.(*net.UnixListener).SetDeadline(time.Time{})
	ul := any.(*net.UnixListener)
	_ = ul.SetDeadline(time.Time{})
	tl, _ := any.(*net.TCPListener)
	_ = tl.SetDeadline(time.Time{})
	ln, _ := net.ListenTCP("tcp", nil)
	_ = ln.SetDeadline(time.Time{})
	un, _ := net.ListenUnix("unix", nil)
	_ = un.SetDeadline(time.Time{})
}

// A method value is a deadline call that is made later.
func methodValues(c net.Conn, w http.ResponseWriter, f *os.File) {
	set := c.SetDeadline
	_ = set
	read := c.SetReadDeadline // own:ok a reason
	_ = read
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline
	_ = f.SetDeadline
	_ = http.NewResponseController(w).SetDeadline
	_ = c.SetWriteDeadline
}

func afterFuncs(ctx context.Context, c net.Conn) {
	context.AfterFunc(ctx, func() { c.Close() })
	context.AfterFunc(ctx, func() { c.Close() }) // own:ok it cancels a context only
	joined.AfterFunc(ctx, func() { c.Close() })
	joined.AfterFunc(ctx, func() { c.Close() }) // own:ok it cancels a context only
	AfterFunc := func() {}
	AfterFunc()
}

type Embeds struct{ net.Conn }
type Pointer struct{ *net.UnixConn }
type Tcp struct{ *net.TCPConn }
type Tls struct {
	*tls.Conn
	extra int
}
type Aliased struct{ n.Conn }
type Fine struct {
	conn net.Conn
	l    net.Listener
	net.Addr
}
type Allowed struct {
	net.Conn // own:ok public API since v1
}

var anonymous = struct{ net.Conn }{}

type OwnEmbeds struct{ *own.Conn }
type OwnValue struct{ own.Conn }

// An interface of the file that embeds net.Conn, directly or through another
// one, makes a struct that embeds it a connection type.
type connIface interface {
	net.Conn
	Extra()
}
type nested interface{ connIface }
type plain interface{ Close() error }
type ViaIface struct{ connIface }
type ViaNested struct {
	nested
	n int
}
type ViaPlain struct{ plain }
type NamedField struct{ connIface connIface }
`

func TestConnectionRules(t *testing.T) {
	root := t.TempDir()
	write(t, root, "internal/x/x.go", strings.ReplaceAll(connSource, "@OWN@", ownDir))
	found, err := scan(root)
	if err != nil {
		t.Fatal(err)
	}
	// afterfunc has no baseline any more: its two findings are always reported,
	// and no rule reports anything the list below and this one do not name.
	after, fsutilFindings := 0, 0
	deadlines := map[string]int{}
	embeds := map[string]int{}
	for _, f := range found {
		switch {
		case f.rule == "deadline":
			deadlines[f.fn]++
		case f.rule == "embed":
			embeds[f.fn]++
		case f.rule == "afterfunc":
			after++
			if f.fn != "afterFuncs" {
				t.Errorf("unexpected afterfunc finding in %s", f.fn)
			}
		case f.rule == "fsutil" && f.fn == "notConnections":
			fsutilFindings++ // the one is the net.ListenUnix there, a raw Unix listener
		case !baselinedRules[f.rule]:
			t.Errorf("unexpected %s finding in %s", f.rule, f.fn)
		}
	}
	if after != 2 {
		t.Fatalf("afterfunc findings: %d, want 2 (context.AfterFunc and joined.AfterFunc)", after)
	}
	if fsutilFindings != 1 {
		t.Fatalf("fsutil findings in notConnections: %d, want 1 (its net.ListenUnix)", fsutilFindings)
	}
	// deadline has no baseline any more either: every finding is reported.
	wantDeadlines := map[string]int{
		"controllers":  1, // only other.SetDeadline: the three controllers are exempt
		"deadlines":    4, // three bare calls, and an annotation without a reason
		"methodValues": 2, // set := c.SetDeadline, and c.SetWriteDeadline; not the annotated one, the controllers or the file
	}
	if !reflect.DeepEqual(deadlines, wantDeadlines) {
		t.Fatalf("deadline findings %v, want %v", deadlines, wantDeadlines)
	}
	// embed has no baseline either: every finding is reported.
	wantEmbeds := map[string]int{"-": 1, "Aliased": 1, "Embeds": 1, "OwnEmbeds": 1, "OwnValue": 1, "Pointer": 1, "Tcp": 1, "Tls": 1, "ViaIface": 1, "ViaNested": 1}
	if !reflect.DeepEqual(embeds, wantEmbeds) {
		t.Fatalf("embed findings %v, want %v", embeds, wantEmbeds)
	}
}

// The rules cover the core, the SDK and the main binary, and not the
// plugins, the scripts, the packages that implement the primitives, or tests.
func TestConnectionRulesScope(t *testing.T) {
	src := "package x\n\nimport (\n\t\"net\"\n\t\"time\"\n)\n\nfunc f(c net.Conn) { _ = c.SetDeadline(time.Time{}) }\n\ntype T struct{ net.Conn }\n"
	files := []struct {
		path    string
		flagged bool
	}{
		{"internal/peer/x.go", true},
		{"sdk/go/link/x.go", true},
		{"cmd/warren/x.go", true},
		{"cmd/warren/sub/x.go", true},
		{"plugins/warren-link-ssh/x.go", false},
		{"cmd/warrenfake/x.go", false},
		{"scripts/x/x.go", false},
		{"sdk/go/lib/own/x.go", false},
		{"sdk/go/lib/handover/x.go", false},
		{"sdk/go/lib/httpx/x.go", false},
		{"sdk/go/testkit/conntest/x.go", false},
		{"internal/peer/x_test.go", false},
		{"internal/ownership/x.go", true}, // a prefix of the name is not the directory
	}
	for _, f := range files {
		root := t.TempDir()
		write(t, root, f.path, src)
		got, err := lint(root)
		if err != nil {
			t.Fatal(err)
		}
		if flagged := len(got) > 0; flagged != f.flagged {
			t.Errorf("%s: flagged %v (%v), want %v", f.path, flagged, got, f.flagged)
		}
	}
}

// own.Wrap of a net.Conn parameter is a second owner of the caller's
// connection, made behind its back.
func TestWrapOfAParameter(t *testing.T) {
	const src = `package x

import (
	"net"

	"example.com/warren/@OWN@"
)

func adopts(c net.Conn) *own.Conn { return own.Wrap(c) }

func fine(c net.Conn) *own.Conn {
	d, _ := net.Dial("tcp", "x")
	_ = c
	return own.Wrap(d)
}

func annotated(c net.Conn) *own.Conn { return own.Wrap(c) } // own:ok the one place that is handed a socket

func takesOwn(c *own.Conn) *own.Conn { return c }

func aliased(c net.Conn) *own.Conn {
	x := c
	return own.Wrap(x)
}

func aliasedByVar(c net.Conn) *own.Conn {
	var x = c
	y := x
	return own.Wrap(y)
}

func parenthesised(c net.Conn) *own.Conn { return own.Wrap((c)) }

func tcp(c *net.TCPConn) *own.Conn { return own.Wrap(c) }

func unix(c *net.UnixConn) *own.Conn { return own.Wrap(c) }

func aliasOfAFreshOne(c net.Conn) *own.Conn {
	x, _ := net.Dial("tcp", "x")
	_ = c
	return own.Wrap(x)
}

func asserted(c net.Conn) *own.Conn { return own.Wrap(c.(*net.TCPConn)) }

func assertedAlias(c net.Conn) *own.Conn {
	x := c
	return own.Wrap(x.(*net.UnixConn))
}

func converted(c net.Conn) *own.Conn { return own.Wrap(net.Conn(c)) }

func fresh(c net.Conn) *own.Conn {
	x, _ := net.Dial("tcp", "x")
	_ = c
	return own.Wrap(x.(*net.TCPConn))
}
`
	got := lintRoot(t, map[string]string{"internal/x/x.go": strings.ReplaceAll(src, "@OWN@", ownDir)})
	var lines []int
	for _, g := range got {
		n, _ := strconv.Atoi(strings.Split(g, ":")[1])
		lines = append(lines, n)
	}
	slices.Sort(lines)
	if want := []int{9, 23, 29, 32, 34, 36, 44, 48, 51}; !slices.Equal(lines, want) {
		t.Fatalf("got %q at lines %v, want lines %v", got, lines, want)
	}
}
