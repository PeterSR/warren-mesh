package gvisorcompat

import (
	"bytes"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/build"
	"go/constant"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

const gvisorModule = "gvisor.dev/gvisor"

// listedPkg is what the gate needs of go list -json.
type listedPkg struct {
	ImportPath string
	Dir        string
	Standard   bool
	GoFiles    []string
	SFiles     []string
	ImportMap  map[string]string
	Module     *struct {
		Path      string
		Version   string
		GoVersion string
	}
}

func (p *listedPkg) isGVisor() bool {
	return p.Module != nil && p.Module.Path == gvisorModule
}

// moduleDir is the plugin module's root, two levels up from this package.
func moduleDir(t testing.TB) string {
	t.Helper()
	d, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// listDeps lists the module's non-test dependencies for linux and arch, with
// the files that compile under that target only.
func listDeps(t testing.TB, arch string) map[string]*listedPkg {
	t.Helper()
	cmd := exec.Command("go", "list", "-deps", "-json=ImportPath,Dir,Standard,GoFiles,SFiles,ImportMap,Module", "./...")
	cmd.Dir = moduleDir(t)
	cmd.Env = append(os.Environ(), "GOWORK=off", "CGO_ENABLED=0", "GOOS=linux", "GOARCH="+arch)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list: %v\n%s", err, stderr.String())
	}
	pkgs := map[string]*listedPkg{}
	dec := json.NewDecoder(bytes.NewReader(out))
	for dec.More() {
		p := new(listedPkg)
		if err := dec.Decode(p); err != nil {
			t.Fatal(err)
		}
		pkgs[p.ImportPath] = p
	}
	return pkgs
}

// world type-checks packages of one target from source, on demand, with
// function bodies ignored: the gate reads declarations only.
type world struct {
	t     testing.TB
	arch  string
	fset  *token.FileSet
	pkgs  map[string]*listedPkg
	done  map[string]*types.Package
	files map[string][]*ast.File
	sizes types.Sizes
}

func newWorld(t testing.TB, arch string) *world {
	return &world{
		t: t, arch: arch, fset: token.NewFileSet(), pkgs: listDeps(t, arch),
		done: map[string]*types.Package{}, files: map[string][]*ast.File{},
		sizes: types.SizesFor("gc", arch),
	}
}

type srcImporter struct {
	w    *world
	from *listedPkg
}

func (i srcImporter) Import(path string) (*types.Package, error) {
	if path == "unsafe" {
		return types.Unsafe, nil
	}
	if m, ok := i.from.ImportMap[path]; ok {
		path = m
	}
	return i.w.load(path)
}

func (w *world) parse(p *listedPkg) []*ast.File {
	var files []*ast.File
	for _, name := range p.GoFiles {
		f, err := parser.ParseFile(w.fset, filepath.Join(p.Dir, name), nil, parser.ParseComments|parser.SkipObjectResolution)
		if err != nil {
			w.t.Fatalf("parsing %s: %v", name, err)
		}
		files = append(files, f)
	}
	return files
}

// load type-checks a package. Errors the checker reports are ignored: a
// package of the runtime refers to what assembly and the linker supply. A
// missing object is reported by the check that wanted it.
func (w *world) load(path string) (*types.Package, error) {
	if p, ok := w.done[path]; ok {
		return p, nil
	}
	lp, ok := w.pkgs[path]
	if !ok {
		return nil, fmt.Errorf("gvisorcompat: %s is not a dependency of the module", path)
	}
	files := w.parse(lp)
	cfg := types.Config{
		Importer:         srcImporter{w, lp},
		Sizes:            w.sizes,
		IgnoreFuncBodies: true,
		FakeImportC:      true,
		Error:            func(error) {},
		GoVersion:        "go" + strings.TrimPrefix(runtime.Version(), "go")[:strings.LastIndex(strings.TrimPrefix(runtime.Version(), "go"), ".")],
	}
	pkg, _ := cfg.Check(path, w.fset, files, nil)
	w.done[path] = pkg
	w.files[path] = files
	return pkg, nil
}

func (w *world) mustLoad(path string) *types.Package {
	w.t.Helper()
	p, err := w.load(path)
	if err != nil {
		w.t.Fatal(err)
	}
	return p
}

// ---- discovery ----

var (
	annotation  = regexp.MustCompile(`\+check(const|offset|alignedoffset|size)\b(.*)`)
	asmDefine   = regexp.MustCompile(`(?m)^\s*#define\s+(\w*OFFSET\w*)\s+(\d+)`)
	constPrefix = regexp.MustCompile(`^(WaitReason|TraceBlock)[A-Z]`)
)

func lowerFirst(s string) string {
	r, n := utf8.DecodeRuneInString(s)
	return string(unicode.ToLower(r)) + s[n:]
}

// discover collects, from every compiled file of every gVisor package, the
// assumptions about the Go it is built with. Problems it cannot read into a
// check come back as strings, as a failure of the gate.
func (w *world) discover() (found []Check, problems []string) {
	var paths []string
	for p, lp := range w.pkgs {
		if lp.isGVisor() {
			paths = append(paths, p)
		}
	}
	sort.Strings(paths)
	for _, path := range paths {
		lp := w.pkgs[path]
		for _, f := range w.parse(lp) {
			pos := func(p token.Pos) string { return w.fset.Position(p).String() }
			lineText := map[int]string{}
			for _, cg := range f.Comments {
				for _, c := range cg.List {
					lineText[w.fset.Position(c.Pos()).Line] += c.Text
					text := c.Text
					if rest, ok := strings.CutPrefix(text, "//go:linkname "); ok {
						fs := strings.Fields(rest)
						if len(fs) == 2 && isStd(fs[1]) {
							found = append(found, Check{Kind: KindLinkname, Pkg: path, Name: fs[0], Target: fs[1]})
						}
						continue
					}
				}
			}
			for _, d := range f.Decls {
				gd, ok := d.(*ast.GenDecl)
				if !ok || gd.Tok != token.CONST {
					continue
				}
				for _, spec := range gd.Specs {
					vs := spec.(*ast.ValueSpec)
					for _, n := range vs.Names {
						if n.IsExported() && constPrefix.MatchString(n.Name) {
							found = append(found, Check{Kind: KindConst, Pkg: path, Name: n.Name, Target: "runtime." + lowerFirst(n.Name)})
						}
					}
					line := w.fset.Position(vs.Pos()).Line
					m := annotation.FindStringSubmatch(lineText[line])
					if m == nil {
						continue
					}
					if m[1] != "offset" {
						problems = append(problems, fmt.Sprintf("%s: +check%s is not understood by the gate; add support and review it", pos(vs.Pos()), m[1]))
						continue
					}
					c, err := offsetCheck(path, vs, strings.Fields(m[2]))
					if err != nil {
						problems = append(problems, pos(vs.Pos())+": "+err.Error())
						continue
					}
					found = append(found, c)
				}
			}
			// An annotation that is not on a constant line is not understood either.
			for line, text := range lineText {
				if m := annotation.FindStringSubmatch(text); m != nil && !annotatedConstLine(f, w.fset, line) {
					problems = append(problems, fmt.Sprintf("%s:%d: +check%s is not on a constant declaration", w.fset.Position(f.Package).Filename, line, m[1]))
				}
			}
		}
		for _, name := range lp.SFiles {
			data, err := os.ReadFile(filepath.Join(lp.Dir, name))
			if err != nil {
				problems = append(problems, err.Error())
				continue
			}
			for _, m := range asmDefine.FindAllStringSubmatch(string(data), -1) {
				found = append(found, Check{Kind: KindAsmOffset, Arch: w.arch, Pkg: path, Name: m[1]})
			}
		}
	}
	return found, problems
}

func annotatedConstLine(f *ast.File, fset *token.FileSet, line int) bool {
	for _, d := range f.Decls {
		if gd, ok := d.(*ast.GenDecl); ok && gd.Tok == token.CONST {
			for _, s := range gd.Specs {
				if fset.Position(s.Pos()).Line == line {
					return true
				}
			}
		}
	}
	return false
}

// isStd says whether the target of a linkname ("runtime.gopark",
// "internal/abi.x") is in the standard library: its import path has no dot in
// its first element.
func isStd(target string) bool {
	i := strings.LastIndex(target, ".")
	if i < 0 {
		return false
	}
	first, _, _ := strings.Cut(target[:i], "/")
	return !strings.Contains(first, ".")
}

// offsetCheck reads "const x = unsafe.Offsetof(T{}.F) // +checkoffset pkg Type.Field".
func offsetCheck(pkg string, vs *ast.ValueSpec, anno []string) (Check, error) {
	if len(anno) != 2 || len(vs.Values) != 1 {
		return Check{}, fmt.Errorf("a +checkoffset the gate cannot read: %q", anno)
	}
	call, ok := vs.Values[0].(*ast.CallExpr)
	if !ok || len(call.Args) != 1 {
		return Check{}, fmt.Errorf("a +checkoffset on something other than unsafe.Offsetof(T{}.F)")
	}
	sel, ok := call.Args[0].(*ast.SelectorExpr)
	if !ok {
		return Check{}, fmt.Errorf("a +checkoffset on something other than unsafe.Offsetof(T{}.F)")
	}
	lit, ok := sel.X.(*ast.CompositeLit)
	if !ok {
		return Check{}, fmt.Errorf("a +checkoffset on something other than unsafe.Offsetof(T{}.F)")
	}
	tn, ok := lit.Type.(*ast.Ident)
	if !ok {
		return Check{}, fmt.Errorf("a +checkoffset on something other than unsafe.Offsetof(T{}.F)")
	}
	return Check{Kind: KindOffset, Pkg: pkg, Name: tn.Name + "." + sel.Sel.Name, Target: anno[0] + "." + anno[1]}, nil
}

// ---- comparison of the two lists ----

// compare reports a check discovery found that the list lacks, and one the
// list holds that discovery did not find. found is for one arch.
func compare(found, expected []Check, arch string) []string {
	var out []string
	have := map[string]Check{}
	for _, c := range expected {
		if c.Arch == "" || c.Arch == arch {
			have[c.Key()] = c
		}
	}
	seen := map[string]bool{}
	for _, c := range found {
		k := c.Key()
		if c.Arch == "" && c.Kind == KindAsmOffset {
			k = Check{Kind: c.Kind, Arch: arch, Pkg: c.Pkg, Name: c.Name}.Key()
		}
		if seen[k] {
			continue
		}
		seen[k] = true
		e, ok := have[k]
		if !ok {
			// The expected list says "" for both arches; the key then has no arch.
			e, ok = have[Check{Kind: c.Kind, Pkg: c.Pkg, Name: c.Name}.Key()]
		}
		if !ok {
			out = append(out, fmt.Sprintf("gVisor makes a check the list lacks (review it, then add it to expect.go): %s %s %s", c.Kind, c.Pkg, c.Name))
			continue
		}
		if c.Target != "" && c.Target != e.Target {
			out = append(out, fmt.Sprintf("%s %s: gVisor targets %q, the list says %q", c.Kind, c.Name, c.Target, e.Target))
		}
	}
	for k, c := range have {
		if !seen[k] {
			if c.Arch == "" {
				if seen[c.Key()] {
					continue
				}
			}
			out = append(out, fmt.Sprintf("the list holds a check that discovery did not find (a dropped annotation or a moved file): %s %s %s", c.Kind, c.Pkg, c.Name))
		}
	}
	sort.Strings(out)
	return out
}

// ---- the checks themselves ----

// split cuts "internal/abi.MapType.Hasher" at the package: the longest
// prefix that is a loaded package.
func (w *world) splitTarget(target string, parts int) (pkg string, rest []string, ok bool) {
	fs := strings.Split(target, ".")
	if len(fs) < 1+parts {
		return "", nil, false
	}
	return strings.Join(fs[:len(fs)-parts], "."), fs[len(fs)-parts:], true
}

func (w *world) check(c Check) []string {
	switch c.Kind {
	case KindConst:
		return w.checkConst(c)
	case KindOffset:
		return w.checkOffset(c)
	case KindLinkname:
		return w.checkLinkname(c)
	case KindAsmOffset:
		return w.checkAsmOffset(c)
	}
	return []string{"unknown kind " + c.Kind}
}

func (w *world) constOf(pkg, name string) (constant.Value, string) {
	p, err := w.load(pkg)
	if err != nil {
		return nil, err.Error()
	}
	obj, _ := p.Scope().Lookup(name).(*types.Const)
	if obj == nil {
		return nil, fmt.Sprintf("%s has no constant %s", pkg, name)
	}
	return obj.Val(), ""
}

func (w *world) checkConst(c Check) []string {
	if want := "runtime." + lowerFirst(c.Name); c.Target != want {
		return []string{fmt.Sprintf("%s: the pairing rule gives %s, the list says %s", c.Name, want, c.Target)}
	}
	return w.checkConstValue(c)
}

func (w *world) checkConstValue(c Check) []string {
	gv, msg := w.constOf(c.Pkg, c.Name)
	if gv == nil {
		return []string{msg}
	}
	pkg, rest, _ := w.splitTarget(c.Target, 1)
	rv, msg := w.constOf(pkg, rest[0])
	if rv == nil {
		return []string{msg}
	}
	if !constant.Compare(gv, token.EQL, rv) {
		return []string{fmt.Sprintf("%s is %s in gVisor and %s in %s", c.Name, gv, rv, c.Target)}
	}
	return nil
}

// structOf returns the struct type declared as name in a package.
func (w *world) structOf(pkg, name string) (*types.Struct, string) {
	p, err := w.load(pkg)
	if err != nil {
		return nil, err.Error()
	}
	tn, _ := p.Scope().Lookup(name).(*types.TypeName)
	if tn == nil {
		return nil, fmt.Sprintf("%s has no type %s", pkg, name)
	}
	st, _ := tn.Type().Underlying().(*types.Struct)
	if st == nil {
		return nil, fmt.Sprintf("%s.%s is not a struct", pkg, name)
	}
	return st, ""
}

// flat is the leaf fields of a struct, embedded structs expanded, with the
// offsets from its start and the sizes.
type flatField struct {
	name         string
	offset, size int64
}

func (w *world) flatten(st *types.Struct, base int64, prefix string, out *[]flatField) {
	fields := make([]*types.Var, st.NumFields())
	for i := range fields {
		fields[i] = st.Field(i)
	}
	offs := w.sizes.Offsetsof(fields)
	for i, f := range fields {
		if es, ok := f.Type().Underlying().(*types.Struct); ok && f.Embedded() {
			w.flatten(es, base+offs[i], prefix+f.Name()+".", out)
			continue
		}
		*out = append(*out, flatField{prefix + f.Name(), base + offs[i], w.sizes.Sizeof(f.Type())})
	}
}

func (w *world) offsetOf(st *types.Struct, field string) (int64, bool) {
	var all []flatField
	w.flatten(st, 0, "", &all)
	for _, f := range all {
		if f.name == field {
			return f.offset, true
		}
	}
	return 0, false
}

func (w *world) checkOffset(c Check) []string {
	typ, field, _ := strings.Cut(c.Name, ".")
	mine, msg := w.structOf(c.Pkg, typ)
	if mine == nil {
		return []string{msg}
	}
	pkg, rest, _ := w.splitTarget(c.Target, 2)
	real, msg := w.structOf(pkg, rest[0])
	if real == nil {
		return []string{msg}
	}
	var out []string
	mo, ok1 := w.offsetOf(mine, field)
	ro, ok2 := w.offsetOf(real, rest[1])
	switch {
	case !ok1:
		out = append(out, fmt.Sprintf("gVisor's %s has no field %s", typ, field))
	case !ok2:
		out = append(out, fmt.Sprintf("%s.%s has no field %s", pkg, rest[0], rest[1]))
	case mo != ro:
		out = append(out, fmt.Sprintf("%s.%s is at offset %d in gVisor's %s and %d in %s.%s", field, field, mo, typ, ro, pkg, rest[0]))
	}
	// The copy has to match the real type field for field, up to its own end.
	var mf, rf []flatField
	w.flatten(mine, 0, "", &mf)
	w.flatten(real, 0, "", &rf)
	if len(rf) < len(mf) {
		return append(out, fmt.Sprintf("gVisor's %s has %d fields, %s.%s only %d", typ, len(mf), pkg, rest[0], len(rf)))
	}
	for i, f := range mf {
		if f.offset != rf[i].offset || f.size != rf[i].size {
			out = append(out, fmt.Sprintf("field %d of gVisor's %s (%s) is %d bytes at %d; %s.%s has %s with %d bytes at %d",
				i, typ, f.name, f.size, f.offset, pkg, rest[0], rf[i].name, rf[i].size, rf[i].offset))
		}
	}
	return out
}

// pushTarget finds, in a standard package's files, the function that a
// //go:linkname there offers under the symbol, such as runtime's
// legacy_fastrand for runtime.fastrand.
func (w *world) pushTarget(pkg, symbol string) (string, bool) {
	for _, f := range w.files[pkg] {
		for _, cg := range f.Comments {
			for _, c := range cg.List {
				if rest, ok := strings.CutPrefix(c.Text, "//go:linkname "); ok {
					if fs := strings.Fields(rest); len(fs) == 2 && fs[1] == symbol {
						return fs[0], true
					}
				}
			}
		}
	}
	return "", false
}

func (w *world) checkLinkname(c Check) []string {
	pkg, rest, _ := w.splitTarget(c.Target, 1)
	tp, err := w.load(pkg)
	if err != nil {
		return []string{err.Error()}
	}
	// Whichever package pushes the symbol (the runtime does for sync's) is the
	// definition; failing that, the target package's own declaration.
	var fn *types.Func
	if name, ok := w.pushTarget("runtime", c.Target); ok {
		fn, _ = w.done["runtime"].Scope().Lookup(name).(*types.Func)
	}
	if fn == nil {
		fn, _ = tp.Scope().Lookup(rest[0]).(*types.Func)
	}
	if fn == nil {
		return []string{fmt.Sprintf("%s does not exist (no declaration in %s, no push of it in runtime)", c.Target, pkg)}
	}
	mp := w.mustLoad(c.Pkg)
	mine, _ := mp.Scope().Lookup(c.Name).(*types.Func)
	if mine == nil {
		return []string{fmt.Sprintf("%s has no function %s", c.Pkg, c.Name)}
	}
	var out []string
	got := types.TypeString(mine.Type(), func(p *types.Package) string { return p.Name() })
	if got != c.Sig {
		out = append(out, fmt.Sprintf("gVisor declares %s as %s; the list has %s", c.Name, got, c.Sig))
	}
	if a, b := shape(mine.Type(), w.sizes), shape(fn.Type(), w.sizes); a != b {
		out = append(out, fmt.Sprintf("%s has the shape %s in gVisor and %s in %s", c.Name, a, b, c.Target))
	}
	return out
}

// shape reduces a type to what a call across a linkname depends on: sizes and
// kinds, never names. Pointers, uintptr, unsafe.Pointer, maps and channels
// are one machine word.
func shape(t types.Type, sizes types.Sizes) string {
	switch u := t.Underlying().(type) {
	case *types.Signature:
		var sb strings.Builder
		sb.WriteString("func(")
		for i := 0; i < u.Params().Len(); i++ {
			if i > 0 {
				sb.WriteString(",")
			}
			sb.WriteString(shape(u.Params().At(i).Type(), sizes))
		}
		sb.WriteString(")")
		if u.Results().Len() > 0 {
			sb.WriteString("(")
			for i := 0; i < u.Results().Len(); i++ {
				if i > 0 {
					sb.WriteString(",")
				}
				sb.WriteString(shape(u.Results().At(i).Type(), sizes))
			}
			sb.WriteString(")")
		}
		return sb.String()
	case *types.Basic:
		switch {
		case u.Kind() == types.UnsafePointer || u.Kind() == types.Uintptr:
			return "word"
		case u.Info()&types.IsBoolean != 0:
			return "bool"
		case u.Info()&types.IsUnsigned != 0:
			return "u" + strconv.FormatInt(sizes.Sizeof(u)*8, 10)
		case u.Info()&types.IsInteger != 0:
			return "i" + strconv.FormatInt(sizes.Sizeof(u)*8, 10)
		}
		return u.String()
	case *types.Pointer, *types.Map, *types.Chan:
		return "word"
	}
	return "size" + strconv.FormatInt(sizes.Sizeof(t), 10) + ":" + t.Underlying().String()
}

func (w *world) checkAsmOffset(c Check) []string {
	lp := w.pkgs[c.Pkg]
	var value int64 = -1
	for _, name := range lp.SFiles {
		data, err := os.ReadFile(filepath.Join(lp.Dir, name))
		if err != nil {
			return []string{err.Error()}
		}
		for _, m := range asmDefine.FindAllStringSubmatch(string(data), -1) {
			if m[1] == c.Name {
				value, _ = strconv.ParseInt(m[2], 10, 64)
			}
		}
	}
	if value < 0 {
		return []string{fmt.Sprintf("no #define %s in the assembly of %s", c.Name, c.Pkg)}
	}
	pkg, rest, _ := w.splitTarget(c.Target, 2)
	st, msg := w.structOf(pkg, rest[0])
	if st == nil {
		return []string{msg}
	}
	off, ok := w.offsetOf(st, rest[1])
	if !ok {
		return []string{fmt.Sprintf("%s.%s has no field %s", pkg, rest[0], rest[1])}
	}
	if off != value {
		return []string{fmt.Sprintf("%s is %d in the assembly of gVisor and %s.%s.%s is at %d", c.Name, value, pkg, rest[0], rest[1], off)}
	}
	return nil
}

func gateAlways() bool { return os.Getenv("WARREN_GATE_ALWAYS") != "" }

// ---- the gate ----

// TestGate is gate item 2 of the design: for GOARCH amd64 and arm64, every
// check discovery finds is on the list, every check on the list is found, and
// every check holds against GOROOT's sources.
func TestGate(t *testing.T) {
	if testing.Short() && !gateAlways() {
		// Reading the runtime's sources takes a few seconds; the gate runs
		// whole on every change of the module's go.mod or go.sum in CI, and
		// every wireguard job. -short keeps the quick path quick.
		t.Skip("the gVisor gate runs whole, not under -short (set WARREN_GATE_ALWAYS to run it)")
	}
	t.Logf("GOROOT %s, %s", build.Default.GOROOT, runtime.Version())
	if build.Default.GOROOT == "" {
		t.Log("GOROOT unset in go/build")
	}
	for _, arch := range []string{"amd64", "arm64"} {
		t.Run(arch, func(t *testing.T) {
			w := newWorld(t, arch)
			found, problems := w.discover()
			for _, p := range problems {
				t.Error(p)
			}
			for _, p := range compare(found, Expected, arch) {
				t.Error(p)
			}
			n := 0
			for _, c := range Expected {
				if c.Arch != "" && c.Arch != arch {
					continue
				}
				n++
				for _, msg := range w.check(c) {
					t.Errorf("%s %s: %s", c.Kind, c.Name, msg)
				}
			}
			t.Logf("%s: %d checks on the list, %d found", arch, n, len(found))
		})
	}
}

// TestGVisorGoLine is gate item 1 for gVisor: its go line is not above the Go
// that runs the gate (the release Go in CI).
func TestGVisorGoLine(t *testing.T) {
	w := &world{t: t}
	w.pkgs = listDeps(t, "amd64")
	for _, p := range w.pkgs {
		if p.isGVisor() {
			if goLE(p.Module.GoVersion, strings.TrimPrefix(runtime.Version(), "go")) {
				return
			}
			t.Fatalf("gVisor's go line %s is above this Go (%s)", p.Module.GoVersion, runtime.Version())
		}
	}
	t.Fatal("gVisor is not a dependency of the module")
}

// goLE compares dotted Go versions numerically.
func goLE(a, b string) bool {
	as, bs := strings.Split(a, "."), strings.Split(b, ".")
	for i := 0; i < 3; i++ {
		x, y := 0, 0
		if i < len(as) {
			x, _ = strconv.Atoi(as[i])
		}
		if i < len(bs) {
			y, _ = strconv.Atoi(bs[i])
		}
		if x != y {
			return x < y
		}
	}
	return true
}
