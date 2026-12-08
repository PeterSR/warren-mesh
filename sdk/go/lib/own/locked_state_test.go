package own

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"testing"
)

// The half close state is guarded by state.mu and reached through
// (*state).withHC alone, which runs a function on it with the lock held (and,
// in the owntest build, asserts that it is held): Interrupt decides under the
// lock, and the order suites treat its body as atomic. Any other way in would
// bypass both, so this parses every file of the package, tests included, and
// fails on:
//   - a selector hc outside withHC (so `s.hc.wclosed`, `h := &s.hc`);
//   - a literal that sets hc, or any literal of halfClose;
//   - an embedded halfClose, or a halfClose field outside state's hc;
//   - a selector wclosed outside a function literal that is the argument of a
//     call of withHC, and a use of that literal's parameter other than as the
//     operand of such a selector (so the pointer cannot leave the lock);
//   - an argument of withHC that is not a function literal (a named function
//     could keep the pointer), a variable of type halfClose, and new(halfClose);
//   - a method named withHC on anything but *state, a plain function named
//     withHC, and any method named locked.
func TestHalfCloseStateIsReachedOnlyThroughWithHC(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil || len(files) == 0 {
		t.Fatalf("no source files: %v", err)
	}
	fset := token.NewFileSet()
	for _, name := range files {
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		bad := func(n ast.Node, format string) { t.Errorf("%s: %s", fset.Position(n.Pos()), format) }
		isWithHC := func(d ast.Decl) bool {
			fn, ok := d.(*ast.FuncDecl)
			if !ok || fn.Name.Name != "withHC" || fn.Recv == nil || len(fn.Recv.List) == 0 {
				return false
			}
			star, ok := fn.Recv.List[0].Type.(*ast.StarExpr)
			if !ok {
				return false
			}
			id, ok := star.X.(*ast.Ident)
			return ok && id.Name == "state"
		}
		// The literals that are arguments of withHC calls, and their parameter.
		allowed := map[*ast.FuncLit]*ast.Ident{}
		ast.Inspect(f, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok || sel.Sel.Name != "withHC" || len(call.Args) != 1 {
				return true
			}
			if lit, ok := call.Args[0].(*ast.FuncLit); ok && len(lit.Type.Params.List) == 1 && len(lit.Type.Params.List[0].Names) == 1 {
				allowed[lit] = lit.Type.Params.List[0].Names[0]
			} else {
				bad(call, "withHC takes a function literal with one named parameter")
			}
			return true
		})
		for _, decl := range f.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok {
				recvState := false
				if fn.Recv != nil {
					if star, ok := fn.Recv.List[0].Type.(*ast.StarExpr); ok {
						if id, ok := star.X.(*ast.Ident); ok && id.Name == "state" {
							recvState = true
						}
					}
				}
				if (fn.Name.Name == "withHC" && !recvState && fn.Recv != nil) || (fn.Name.Name == "withHC" && fn.Recv == nil) || (fn.Name.Name == "locked" && fn.Recv != nil) {
					bad(fn, "withHC must be a method of *state, and nothing else may be called locked")
				}
			}
			if isWithHC(decl) {
				continue // the one place that selects hc
			}
			ast.Inspect(decl, func(n ast.Node) bool {
				switch n := n.(type) {
				case *ast.SelectorExpr:
					if n.Sel.Name == "hc" {
						bad(n, "the half close state is used directly; go through (*state).withHC")
					}
				case *ast.ValueSpec:
					if id, ok := n.Type.(*ast.Ident); ok && id.Name == "halfClose" {
						bad(n, "a variable of type halfClose")
					}
				case *ast.CallExpr:
					if fun, ok := n.Fun.(*ast.Ident); ok && fun.Name == "new" && len(n.Args) == 1 {
						if id, ok := n.Args[0].(*ast.Ident); ok && id.Name == "halfClose" {
							bad(n, "new(halfClose)")
						}
					}
				case *ast.CompositeLit:
					if id, ok := n.Type.(*ast.Ident); ok && id.Name == "halfClose" {
						bad(n, "a literal of halfClose")
					}
					for _, e := range n.Elts {
						if kv, ok := e.(*ast.KeyValueExpr); ok {
							if k, ok := kv.Key.(*ast.Ident); ok && k.Name == "hc" {
								bad(n, "a literal that sets hc")
							}
						}
					}
				case *ast.StructType:
					for _, fld := range n.Fields.List {
						if id, ok := fld.Type.(*ast.Ident); ok && id.Name == "halfClose" && (len(fld.Names) == 0 || fld.Names[0].Name != "hc") {
							bad(fld, "halfClose embedded or held outside state.hc")
						}
					}
				}
				return true
			})
			// wclosed: only inside an allowed literal, on its parameter.
			var walk func(n ast.Node, param *ast.Ident)
			walk = func(n ast.Node, param *ast.Ident) {
				ast.Inspect(n, func(m ast.Node) bool {
					switch m := m.(type) {
					case *ast.FuncLit:
						if m == n {
							return true
						}
						if p, ok := allowed[m]; ok {
							walk(m.Body, p)
						} else {
							walk(m.Body, nil)
						}
						return false
					case *ast.SelectorExpr:
						if m.Sel.Name == "wclosed" {
							id, ok := m.X.(*ast.Ident)
							if param == nil || !ok || id.Name != param.Name {
								bad(m, "wclosed is used outside a withHC function, or not on its parameter")
							}
							return false // the operand is the parameter: fine
						}
					case *ast.Ident:
						if param != nil && m.Name == param.Name && m != param {
							bad(m, "the withHC parameter is used other than as the operand of .wclosed: the pointer must not leave the lock")
						}
					}
					return true
				})
			}
			walk(decl, nil)
		}
	}
}
