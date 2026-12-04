package main

import (
	"go/ast"
)

// testgoAllowed are the methods of *testing.T that a test may call from
// another goroutine: they record or report, and neither ends the test nor
// depends on it still running. Fatal, FailNow, Skip and the rest end the
// calling goroutine, which is the wrong one; go vet finds those. What it
// misses is the test handed on to a helper that does the same, so any other
// use of t inside a go statement is refused.
var testgoAllowed = map[string]bool{"Error": true, "Errorf": true, "Log": true, "Logf": true, "Name": true, "Helper": true}

// checkTestGoroutines flags, in a test file, a use inside a goroutine of a
// *testing.T, *testing.B or testing.TB variable declared outside that
// goroutine, other than as the receiver of a method in testgoAllowed.
// Results go back to the test goroutine on a channel, and it asserts. A
// variable that the goroutine itself declares (a subtest's t, inside a
// goroutine that runs it) is its own and is fine.
//
// A goroutine is the operand of a go statement, a function literal passed to
// a method named Go (sync.WaitGroup.Go, errgroup.Group.Go), and a function
// literal held in a local variable that a go statement or a Go call starts
// (f := func() {...}; go f()). The test variable is a parameter, a local
// declared with a testing type, or a local assigned from one (tt := t).
//
// A function literal defined outside the goroutine and called inside it
// (f := func() {...}; go func() { f() }()) is checked as part of it, and a
// test converted to another testing type (testing.TB(t)) is still the test.
//
// Out of scope: a test stored in a struct field and used through it, a
// function declared at package level and started with go (it can only have
// the test by parameter, which the go statement passes and is flagged), and
// a test passed on through a function's result. go vet and review catch the
// rest.
func checkTestGoroutines(r *reporter, f *ast.File) {
	testing := ""
	for name, path := range importPaths(f) {
		if path == "testing" {
			testing = name
		}
	}
	if testing == "" {
		return
	}
	isTestingType := func(typ ast.Expr) bool {
		if p, ok := typ.(*ast.ParenExpr); ok {
			typ = p.X
		}
		if star, ok := typ.(*ast.StarExpr); ok {
			typ = star.X
		}
		sel, ok := typ.(*ast.SelectorExpr)
		if !ok {
			return false
		}
		if pkg, ok := sel.X.(*ast.Ident); !ok || pkg.Name != testing || pkg.Obj != nil {
			return false
		}
		switch sel.Sel.Name {
		case "T", "B", "TB", "F":
			return true
		}
		return false
	}
	// testVar returns the declaration of the test variable that id names, or nil.
	var testVar func(id *ast.Ident, depth int) ast.Node
	// isTestExpr reports whether e is a test variable, or one converted to
	// another testing type: testing.TB(t), (*testing.T)(tb).
	var isTestExpr func(e ast.Expr, depth int) bool
	isTestExpr = func(e ast.Expr, depth int) bool {
		switch e := e.(type) {
		case *ast.Ident:
			return testVar(e, depth+1) != nil
		case *ast.ParenExpr:
			return isTestExpr(e.X, depth)
		case *ast.CallExpr:
			return len(e.Args) == 1 && isTestingType(e.Fun) && isTestExpr(e.Args[0], depth)
		}
		return false
	}
	testVar = func(id *ast.Ident, depth int) ast.Node {
		if id.Obj == nil || id.Obj.Kind != ast.Var || depth > 8 {
			return nil
		}
		switch d := id.Obj.Decl.(type) {
		case *ast.Field:
			if isTestingType(d.Type) {
				return d
			}
		case *ast.ValueSpec:
			if d.Type != nil && isTestingType(d.Type) {
				return d
			}
			for i, n := range d.Names {
				if n.Obj == id.Obj && len(d.Values) == len(d.Names) {
					if isTestExpr(d.Values[i], depth) {
						return d
					}
				}
			}
		case *ast.AssignStmt:
			for i, l := range d.Lhs {
				if li, ok := l.(*ast.Ident); ok && li.Obj == id.Obj && len(d.Lhs) == len(d.Rhs) {
					if isTestExpr(d.Rhs[i], depth) {
						return d
					}
				}
			}
		}
		return nil
	}
	// funcLit returns the function literal that the local variable id holds.
	funcLit := func(id *ast.Ident) *ast.FuncLit {
		if id.Obj == nil || id.Obj.Kind != ast.Var {
			return nil
		}
		switch d := id.Obj.Decl.(type) {
		case *ast.AssignStmt:
			for i, l := range d.Lhs {
				if li, ok := l.(*ast.Ident); ok && li.Obj == id.Obj && len(d.Lhs) == len(d.Rhs) {
					fl, _ := d.Rhs[i].(*ast.FuncLit)
					return fl
				}
			}
		case *ast.ValueSpec:
			for i, n := range d.Names {
				if n.Obj == id.Obj && len(d.Values) == len(d.Names) {
					fl, _ := d.Values[i].(*ast.FuncLit)
					return fl
				}
			}
		}
		return nil
	}
	reported := map[*ast.Ident]bool{}
	visited := map[*ast.FuncLit]bool{}
	// inspect checks body, a goroutine whose extent is scope: a test
	// variable declared inside scope is its own. A function literal that the
	// goroutine calls through a local variable runs in the goroutine too, so
	// it is checked the same way, on its own extent.
	var inspect func(body, scope ast.Node)
	inspect = func(body, scope ast.Node) {
		// Receivers of allowed methods are fine; collect them first. So is
		// the test variable inside a conversion that is such a receiver.
		fine := map[*ast.Ident]bool{}
		ast.Inspect(body, func(m ast.Node) bool {
			if sel, ok := m.(*ast.SelectorExpr); ok && testgoAllowed[sel.Sel.Name] {
				x := sel.X
				for {
					if p, ok := x.(*ast.ParenExpr); ok {
						x = p.X
					} else if c, ok := x.(*ast.CallExpr); ok && len(c.Args) == 1 && isTestingType(c.Fun) {
						x = c.Args[0]
					} else {
						break
					}
				}
				if id, ok := x.(*ast.Ident); ok {
					fine[id] = true
				}
			}
			return true
		})
		defer func() {
			ast.Inspect(body, func(m ast.Node) bool {
				if call, ok := m.(*ast.CallExpr); ok {
					if id, ok := call.Fun.(*ast.Ident); ok {
						if fl := funcLit(id); fl != nil && !visited[fl] && !(scope.Pos() <= fl.Pos() && fl.End() <= scope.End()) {
							visited[fl] = true
							inspect(fl, fl)
						}
					}
				}
				return true
			})
		}()
		ast.Inspect(body, func(m ast.Node) bool {
			id, ok := m.(*ast.Ident)
			if !ok || fine[id] || reported[id] {
				return true
			}
			decl := testVar(id, 0)
			if decl == nil || (scope.Pos() <= decl.Pos() && decl.End() <= scope.End()) {
				return true
			}
			reported[id] = true
			r.flag("testgo", id.Pos(), id.Name+" (the test's "+id.Name+") is used by another goroutine")
			return true
		})
	}
	// A function literal held in a variable, where it starts a goroutine.
	started := func(e ast.Expr) {
		if id, ok := e.(*ast.Ident); ok {
			if fl := funcLit(id); fl != nil {
				inspect(fl, fl)
			}
		}
	}
	ast.Inspect(f, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.GoStmt:
			inspect(n, n)
			started(n.Call.Fun)
		case *ast.CallExpr:
			sel, ok := n.Fun.(*ast.SelectorExpr)
			if !ok || sel.Sel.Name != "Go" {
				return true
			}
			for _, a := range n.Args {
				if fl, ok := a.(*ast.FuncLit); ok {
					inspect(fl, fl)
				}
				started(a)
			}
		}
		return true
	})
}
