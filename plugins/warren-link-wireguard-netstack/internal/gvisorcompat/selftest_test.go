package gvisorcompat

import (
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"strings"
	"testing"
)

// TestChecksCanFail shows the checks are not vacuous: each kind is pointed at
// a wrong target of the Go in use and has to object.
func TestChecksCanFail(t *testing.T) {
	if testing.Short() && !gateAlways() {
		t.Skip("see TestGate")
	}
	w := newWorld(t, targets[0])
	byName := map[string]Check{}
	for _, c := range Expected {
		byName[c.Name] = c
	}
	expectFail := func(name string, c Check, wantInMessage string) {
		t.Helper()
		var msgs []string
		if c.Kind == KindConst {
			msgs = w.checkConstValue(c)
		} else {
			msgs = w.check(c)
		}
		if len(msgs) == 0 {
			t.Errorf("%s: a wrong target passed", name)
			return
		}
		if !strings.Contains(strings.Join(msgs, "\n"), wantInMessage) {
			t.Errorf("%s: %q does not mention %q", name, msgs, wantInMessage)
		}
	}
	c := byName["WaitReasonSelect"]
	c.Target = "runtime.waitReasonSemacquire"
	expectFail("const", c, "WaitReasonSelect is")

	c = byName["maptype.Hasher"]
	c.Target = "internal/abi.MapType.Elem"
	expectFail("offset", c, "offset")

	c = byName["gopark"]
	c.Target = "runtime.wakep"
	expectFail("linkname shape", c, "shape")
	c = byName["gopark"]
	c.Sig = "func()"
	expectFail("linkname signature", c, "the list has")
	c = byName["gopark"]
	c.Target = "runtime.noSuchFunction"
	expectFail("linkname missing", c, "does not exist")

	c = byName["NMSPINNING_OFFSET"]
	c.Target = "runtime.schedt.goidgen"
	expectFail("asm offset", c, "NMSPINNING_OFFSET is")

	c = byName["NMSPINNING_OFFSET"]
	c.Size = 8
	expectFail("asm field size", c, "bytes")

	c = byName["runtime·sched"]
	c.Type = "runtime.mheap"
	expectFail("asm symbol type", c, "the list says")
	c = byName["runtime·sched"]
	c.Name, c.Target = "runtime·noSuchSymbol", "runtime.noSuchSymbol"
	expectFail("asm symbol missing", c, "no noSuchSymbol")

	c = byName["fastrandn"]
	c.Sig = "func(n uint64) uint64"
	expectFail("wireguard-go linkname", c, "the list has")

	// And the pairing rule.
	c = byName["WaitReasonSelect"]
	c.Target = "runtime.waitReasonSemacquire"
	if len(w.checkConst(c)) == 0 {
		t.Error("the pairing rule was not enforced")
	}

	// The readers reach into the runtime: the type the assembly offset names is there.
	st, msg := w.structOf("runtime", "schedt")
	if st == nil {
		t.Fatal(msg)
	}
	if off, ok := w.offsetOf(st, "nmspinning"); !ok || off == 0 {
		t.Errorf("schedt.nmspinning offset %d, found %v", off, ok)
	}
}

func TestCompare(t *testing.T) {
	list := []Check{
		{Kind: KindConst, Pkg: "p", Name: "A", Target: "runtime.a"},
		{Kind: KindAsmOffset, Arch: "amd64", Pkg: "p", Name: "X_OFFSET", Target: "runtime.t.f"},
	}
	cases := []struct {
		name   string
		found  []Check
		arch   string
		wants  string
		wantOK bool
	}{
		{"same", []Check{{Kind: KindConst, Pkg: "p", Name: "A", Target: "runtime.a"}, {Kind: KindAsmOffset, Arch: "amd64", Pkg: "p", Name: "X_OFFSET"}}, "amd64", "", true},
		{"arm64 has no asm", []Check{{Kind: KindConst, Pkg: "p", Name: "A", Target: "runtime.a"}}, "arm64", "", true},
		{"a new check", []Check{{Kind: KindConst, Pkg: "p", Name: "A"}, {Kind: KindConst, Pkg: "p", Name: "B"}, {Kind: KindAsmOffset, Arch: "amd64", Pkg: "p", Name: "X_OFFSET"}}, "amd64", "the list lacks", false},
		{"a dropped check", []Check{{Kind: KindAsmOffset, Arch: "amd64", Pkg: "p", Name: "X_OFFSET"}}, "amd64", "did not find", false},
		{"a moved target", []Check{{Kind: KindConst, Pkg: "p", Name: "A", Target: "runtime.b"}, {Kind: KindAsmOffset, Arch: "amd64", Pkg: "p", Name: "X_OFFSET"}}, "amd64", "targets", false},
	}
	for _, c := range cases {
		got := strings.Join(compare(c.found, list, c.arch, "linux"), "\n")
		if c.wantOK && got != "" || !c.wantOK && !strings.Contains(got, c.wants) {
			t.Errorf("%s: %q, want %q", c.name, got, c.wants)
		}
	}
}

func TestShape(t *testing.T) {
	src := `package p
import "unsafe"
type g struct{}
type reason uint8
func a(f func(*g, unsafe.Pointer) bool, lock unsafe.Pointer, r reason, n int) {}
func b(f func(uintptr, unsafe.Pointer) bool, lock unsafe.Pointer, r uint8, n int) {}
func c(f func(uintptr, unsafe.Pointer) bool, lock unsafe.Pointer, r uint16, n int) {}
func d(f func(uintptr, unsafe.Pointer) bool, lock unsafe.Pointer, r uint8, n int) int { return 0 }
func e(f func(uintptr, unsafe.Pointer) bool, lock unsafe.Pointer, r uint8, n int32) {}
`
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "p.go", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	conf := types.Config{Importer: importer.Default(), Sizes: types.SizesFor("gc", "amd64")}
	pkg, err := conf.Check("p", fset, []*ast.File{f}, nil)
	if err != nil {
		t.Fatal(err)
	}
	sh := func(n string) string { return shape(pkg.Scope().Lookup(n).Type(), conf.Sizes) }
	if sh("a") != sh("b") {
		t.Errorf("a and b differ only by names and a pointer held as a uintptr: %s %s", sh("a"), sh("b"))
	}
	for _, o := range []string{"c", "d", "e"} {
		if sh("a") == sh(o) {
			t.Errorf("a and %s have different shapes but compare equal: %s", o, sh(o))
		}
	}
}

func TestGoLE(t *testing.T) {
	for _, c := range []struct {
		a, b string
		le   bool
	}{{"1.26.3", "1.26.11", true}, {"1.26.11", "1.26.3", false}, {"1.26.3", "1.26.3", true}, {"1.27.1", "1.26.11", false}, {"1.26", "1.26.0", true}} {
		if goLE(c.a, c.b) != c.le {
			t.Errorf("goLE(%s, %s) = %v", c.a, c.b, !c.le)
		}
	}
}

func TestAsmReaders(t *testing.T) {
	src := `#include "textflag.h"
#define NMSPINNING_OFFSET 116
// ADDQ $77, AX is a comment
/* LEAQ runtime·hidden(SB), AX */
TEXT ·addrOfSpinning(SB),NOSPLIT|NOFRAME,$0-8
	LEAQ runtime·sched(SB), AX
	ADDQ $NMSPINNING_OFFSET, AX
	MOVQ AX, ret+0(FP)
	CALL ·own(SB)
	RET
`
	if got := strings.Join(asmForeignRefs(src), ","); got != "runtime·sched" {
		t.Errorf("foreign refs %q", got)
	}
	if got := asmRawNumbers(src); len(got) != 0 {
		t.Errorf("a define and a frame offset are not raw numbers: %q", got)
	}
	// A symbol with an offset is still a reference, and its offset is a raw
	// number unless it is an ...OFFSET define.
	if got := strings.Join(asmForeignRefs("\tMOVL runtime·ncpu+4(SB), BX\n"), ","); got != "runtime·ncpu" {
		t.Errorf("a symbol with an offset: refs %q", got)
	}
	if got := asmRawNumbers("\tMOVL runtime·sched+NMSPINNING_OFFSET(SB), BX\n"); len(got) != 0 {
		t.Errorf("an offset by a define: %q", got)
	}
	for _, bad := range []string{
		"\tMOVL runtime·sched+120(SB), BX\n", // beside the existing code
		"\tMOVL runtime·sched+116(SB), AX\n", // in another file
		"\tMOVL runtime·ncpu+4(SB), BX\n",
		"\tMOVL runtime·ncpu-4(SB), BX\n",
	} {
		if got := asmRawNumbers(bad); len(got) != 1 {
			t.Errorf("%q: raw numbers %q", bad, got)
		}
	}
	for _, bad := range []string{"\tADDQ $120, AX\n", "\tMOVQ 8(AX), BX\n", "\tADDQ $0x78, AX\n"} {
		if got := asmRawNumbers(bad); len(got) != 1 {
			t.Errorf("%q: raw numbers %q", bad, got)
		}
	}
}

func TestCompareByOS(t *testing.T) {
	list := []Check{{Kind: KindLinkname, OS: "windows", Pkg: "p", Name: "f", Target: "runtime.f"}}
	found := []Check{{Kind: KindLinkname, Pkg: "p", Name: "f", Target: "runtime.f"}}
	if got := compare(found, list, "amd64", "windows"); len(got) != 0 {
		t.Errorf("windows: %q", got)
	}
	if got := compare(nil, list, "amd64", "linux"); len(got) != 0 {
		t.Errorf("a windows-only check is not expected on linux: %q", got)
	}
	if got := compare(found, list, "amd64", "linux"); len(got) == 0 {
		t.Error("a windows-only check found on linux went unnoticed")
	}
}
