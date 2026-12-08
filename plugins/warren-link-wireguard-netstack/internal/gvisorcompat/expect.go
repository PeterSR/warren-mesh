// Package gvisorcompat is the Go-runtime compatibility gate of the pinned
// gVisor and wireguard-go (wg-link design 5.3). gVisor's pkg/sync copies constants of the Go
// runtime, assumes the layout of runtime types and links to eleven runtime
// and sync functions by name. A Go release that moves any of them makes it
// misbehave without a compile error, so the gate reads the sources of the
// Go in use and checks every one.
//
// This file is the source of truth: the checks reviewed and accepted for the
// pinned gVisor. The test finds the checks gVisor makes (discovery) and fails
// if discovery finds one this list lacks, if this list holds one discovery did
// not find, or if a check does not hold against GOROOT. Only the test uses
// the package; nothing in the binary imports it.
package gvisorcompat

// Kinds of check.
const (
	// KindConst: a constant gVisor copies from the runtime has the value
	// of the runtime's constant. The pairing is fixed: gVisor's name with a
	// lower-case first letter, in package runtime.
	KindConst = "const"
	// KindOffset: a +checkoffset of gVisor. A field of gVisor's copy of a
	// runtime type is at the offset of the field of the real type, and every
	// field of the copy is where the real type has a field of the same size
	// and offset (the layouts match field for field).
	KindOffset = "offset"
	// KindLinkname: a //go:linkname of gVisor into a standard library
	// package. The symbol exists, gVisor's declaration has the Sig below,
	// and has the shape of the target's (names and Go types differ, as for
	// a *g that gVisor holds as a uintptr, but sizes and kinds agree).
	KindLinkname = "linkname"
	// KindAsmOffset: a #define of a struct offset in an assembly file of
	// gVisor has the offset of the field of the runtime type it names.
	KindAsmOffset = "asmoffset"
	// KindAsmSym: a symbol of another package that an assembly file of
	// gVisor names (runtime·sched(SB)). It exists in that package, and has
	// the type the list says.
	KindAsmSym = "asmsym"
)

// Check is one thing gVisor assumes about the Go it is built with.
type Check struct {
	Kind string
	// Arch limits the check to one GOARCH ("" for both amd64 and arm64).
	Arch string
	// OS limits the check to one GOOS ("" for every platform).
	OS string
	// Pkg is the gVisor package that makes the assumption.
	Pkg string
	// Name is what the check is called in Pkg: the constant, the "Type.Field"
	// of gVisor's copy, the local name of the linknamed function, or the
	// name of the #define.
	Name string
	// Target is what it is checked against: "runtime.waitReasonSelect",
	// "internal/abi.MapType.Hasher", "runtime.gopark",
	// "runtime.schedt.nmspinning".
	Target string
	// Sig is gVisor's declaration of a linknamed function, as the type
	// checker prints it (KindLinkname only).
	Sig string
	// Size is the size in bytes the assembly treats a field as (KindAsmOffset
	// only; 0 means unchecked).
	Size int64
	// Type is the Go type of the symbol, as the type checker prints it with
	// package names
	// (KindAsmSym only; "" means unchecked).
	Type string
}

// Key identifies a check for the comparison of the lists.
func (c Check) Key() string { return c.Kind + " " + c.Pkg + " " + c.Name + " " + c.Arch }

const (
	gv   = "gvisor.dev/gvisor/pkg/"
	sync = gv + "sync"
)

// Expected is the reviewed list.
var Expected = []Check{
	{Kind: KindConst, Pkg: sync, Name: "WaitReasonSelect", Target: "runtime.waitReasonSelect"},
	{Kind: KindConst, Pkg: sync, Name: "WaitReasonChanReceive", Target: "runtime.waitReasonChanReceive"},
	{Kind: KindConst, Pkg: sync, Name: "WaitReasonSemacquire", Target: "runtime.waitReasonSemacquire"},
	{Kind: KindConst, Pkg: sync, Name: "TraceBlockSelect", Target: "runtime.traceBlockSelect"},
	{Kind: KindConst, Pkg: sync, Name: "TraceBlockSync", Target: "runtime.traceBlockSync"},

	{Kind: KindOffset, Pkg: sync, Name: "maptype.Hasher", Target: "internal/abi.MapType.Hasher"},

	{Kind: KindLinkname, Pkg: gv + "gohacks", Name: "memmove", Target: "runtime.memmove",
		Sig: "func(to unsafe.Pointer, from unsafe.Pointer, n uintptr)"},
	{Kind: KindLinkname, Pkg: gv + "gohacks", Name: "nanotime", Target: "runtime.nanotime",
		Sig: "func() int64"},
	{Kind: KindLinkname, Pkg: sync, Name: "goyield", Target: "runtime.goyield",
		Sig: "func()"},
	{Kind: KindLinkname, Pkg: sync, Name: "gopark", Target: "runtime.gopark",
		Sig: "func(unlockf func(uintptr, unsafe.Pointer) bool, lock unsafe.Pointer, reason uint8, traceReason sync.TraceBlockReason, traceskip int)"},
	{Kind: KindLinkname, Pkg: sync, Name: "wakep", Target: "runtime.wakep",
		Sig: "func()"},
	{Kind: KindLinkname, Pkg: sync, Name: "goready", Target: "runtime.goready",
		Sig: "func(gp uintptr, traceskip int)"},
	{Kind: KindLinkname, Pkg: sync, Name: "fastrand", Target: "runtime.fastrand",
		Sig: "func() uint32"},
	{Kind: KindLinkname, Pkg: sync, Name: "semacquire", Target: "sync.runtime_Semacquire",
		Sig: "func(addr *uint32)"},
	{Kind: KindLinkname, Pkg: sync, Name: "semrelease", Target: "sync.runtime_Semrelease",
		Sig: "func(addr *uint32, handoff bool, skipframes int)"},
	{Kind: KindLinkname, Pkg: sync, Name: "canSpin", Target: "sync.runtime_canSpin",
		Sig: "func(i int) bool"},
	{Kind: KindLinkname, Pkg: sync, Name: "doSpin", Target: "sync.runtime_doSpin",
		Sig: "func()"},

	// pkg/sync/runtime_spinning_asm_impl_amd64.s reaches runtime.sched.nmspinning
	// by a hard-coded offset. The design's three lists do not name it; the
	// gate found it (arm64 does not use it).
	// gVisor does atomic.AddInt32 on the field, so it has to stay 4 bytes.
	{Kind: KindAsmOffset, Arch: "amd64", Pkg: sync, Name: "NMSPINNING_OFFSET", Target: "runtime.schedt.nmspinning", Size: 4},
	{Kind: KindAsmSym, Arch: "amd64", Pkg: sync, Name: "runtime·sched", Target: "runtime.sched", Type: "runtime.schedt"},

	// wireguard-go's timers.go pushes the same runtime function by name. It is
	// not gVisor's, but it is the same risk.
	{Kind: KindLinkname, Pkg: "golang.zx2c4.com/wireguard/device", Name: "fastrandn", Target: "runtime.fastrandn",
		Sig: "func(n uint32) uint32"},
	// The windows files of wireguard-go push runtime.procyield and runtime.nanotime.
	{Kind: KindLinkname, OS: "windows", Pkg: "golang.zx2c4.com/wireguard/conn", Name: "procyield", Target: "runtime.procyield",
		Sig: "func(cycles uint32)"},
	{Kind: KindLinkname, OS: "windows", Pkg: "golang.zx2c4.com/wireguard/tun", Name: "procyield", Target: "runtime.procyield",
		Sig: "func(cycles uint32)"},
	{Kind: KindLinkname, OS: "windows", Pkg: "golang.zx2c4.com/wireguard/tun", Name: "nanotime", Target: "runtime.nanotime",
		Sig: "func() int64"},
}
