package main

import (
	"go/ast"
	"go/token"
	"go/types"
	"strings"
)

// ownAnnotation allows a flagged connection site; a reason must follow.
const ownAnnotation = "own:ok"

// ownDir is the directory of the connection owner package.
const ownDir = "sdk/go/lib/own"

// joinedDir is the directory of joined, whose AfterFunc is context.AfterFunc
// with a wait: a call of it is the same closer.
const joinedDir = "sdk/go/lib/joined"

// connScope are the directories whose production code owns connections the
// way sdk/go/lib/own says: the core, the SDK, and the main binary. The plugins
// stay out of scope; this split does not change that.
var connScope = []string{"internal", "sdk/go", "cmd/warren"}

// connExempt are the directories that implement what the rules protect: own
// is the one place that sets deadlines and watches contexts for connections,
// handover reads under its own deadline for the one thing that cannot go
// through Step, httpx owns an http.Server's lifetime, and the test helpers
// play far ends that must do what the rules forbid.
var connExempt = []string{"sdk/go/lib/own", "sdk/go/lib/handover", "sdk/go/lib/httpx", "sdk/go/testkit/conntest", "sdk/go/testkit/testfd", "sdk/go/testkit/testwait", "sdk/go/testkit/testproc", "sdk/go/testkit/warrenfake"}

func inConnectionScope(rel string) bool {
	return inDirs(rel, connScope) && !inDirs(rel, connExempt)
}

// deadlineMethods are the net.Conn methods that set a deadline.
var deadlineMethods = map[string]bool{"SetDeadline": true, "SetReadDeadline": true, "SetWriteDeadline": true}

// embeddedConns are the types that a struct must not embed to become a
// connection of its own: a wrapper type that overrides Close or Read is a
// second owner, and one that overrides nothing hides what it wraps from
// io.Copy. A connection that has to run something at close uses own's OnClose.
var embeddedConns = map[string]map[string]bool{
	"net":        {"Conn": true, "UnixConn": true, "TCPConn": true},
	"crypto/tls": {"Conn": true},
}

// checkConnections flags, in a production file of the connection scope:
//
//	deadline   a call of SetDeadline, SetReadDeadline or SetWriteDeadline,
//	           except on an http.ResponseController, an *os.File or a
//	           listener (*net.TCPListener, *net.UnixListener), which the
//	           file knows by a declared type, a constructor or a type
//	           assertion. Deadlines on a connection belong to own.Conn.Step.
//	afterfunc  a call of context.AfterFunc or joined.AfterFunc. A connection that must stop when
//	           a context ends is stopped by Step, or interrupted by a
//	           goroutine that selects on Done; a closure that closes it is a
//	           second closer.
//	wrap       a call of own.Wrap on a function's net.Conn, *net.TCPConn or
//	           *net.UnixConn parameter (or result or receiver), or on a
//	           local that was assigned from one (x := c; own.Wrap(x)). A function that adopts a connection takes
//	           an *own.Conn and its caller passes c.Keep(); Wrap of a
//	           parameter makes a second owner of the caller's connection.
//	           This rule has no baseline.
//	embed      a struct that embeds net.Conn, *net.UnixConn, *net.TCPConn,
//	           *tls.Conn or *own.Conn, or an interface of the same file that
//	           embeds net.Conn (directly, or through another such interface).
//
// A method value (set := c.SetDeadline) is a deadline call that is made
// later, and is flagged as one.
//
// The annotation is // own:ok <reason> on the line (on the field's line for
// embed).
func checkConnections(r *reporter, f *ast.File, allowed map[int]bool) {
	imports := importPaths(f)
	pkgOf := func(e ast.Expr) string {
		if id, ok := e.(*ast.Ident); ok && id.Obj == nil {
			return imports[id.Name]
		}
		return ""
	}
	// isResponseController reports whether e is http.NewResponseController(...).
	isResponseController := func(e ast.Expr) bool {
		call, ok := e.(*ast.CallExpr)
		if !ok {
			return false
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		return ok && sel.Sel.Name == "NewResponseController" && pkgOf(sel.X) == "net/http"
	}
	// Variables this file assigns from http.NewResponseController.
	controllers := map[any]bool{} // keyed by the identifier's object
	ast.Inspect(f, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.AssignStmt:
			if len(n.Rhs) == 1 && isResponseController(n.Rhs[0]) {
				if id, ok := n.Lhs[0].(*ast.Ident); ok && id.Obj != nil {
					controllers[id.Obj] = true
				}
			}
		case *ast.ValueSpec:
			if len(n.Values) == 1 && isResponseController(n.Values[0]) && len(n.Names) > 0 && n.Names[0].Obj != nil {
				controllers[n.Names[0].Obj] = true
			}
		}
		return true
	})
	isOwn := func(e ast.Expr) bool { return strings.HasSuffix(pkgOf(e), "/"+ownDir) }
	// The name of each named struct type; an anonymous one is "-".
	typeNames := map[*ast.StructType]string{}
	ast.Inspect(f, func(n ast.Node) bool {
		if ts, ok := n.(*ast.TypeSpec); ok {
			if st, ok := ts.Type.(*ast.StructType); ok {
				typeNames[st] = ts.Name.Name
			}
		}
		return true
	})
	// The interfaces of this file that embed net.Conn, so that a struct
	// embedding one of them is a connection type too.
	connIfaces := connInterfaces(f, pkgOf)
	// Selectors that are called; any other use of a deadline method is a
	// method value.
	called := map[*ast.SelectorExpr]bool{}
	ast.Inspect(f, func(n ast.Node) bool {
		if call, ok := n.(*ast.CallExpr); ok {
			if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
				called[sel] = true
			}
		}
		return true
	})
	deadline := func(sel *ast.SelectorExpr, pos token.Pos) {
		if isResponseController(sel.X) || notAConn(sel.X, pkgOf, 0) {
			return
		}
		if id, ok := sel.X.(*ast.Ident); ok && id.Obj != nil && controllers[id.Obj] {
			return
		}
		r.flagIn(allowed, "deadline", r.enclosing(pos), pos, sel.Sel.Name+": a connection's deadline is set by own.Conn.Step (or annotate with // "+ownAnnotation+" <reason>)")
	}
	ast.Inspect(f, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.SelectorExpr:
			if deadlineMethods[n.Sel.Name] && !called[n] {
				deadline(n, n.Pos())
			}
		case *ast.CallExpr:
			sel, ok := n.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			switch {
			case deadlineMethods[sel.Sel.Name]:
				deadline(sel, n.Pos())
			case sel.Sel.Name == "Wrap" && isOwn(sel.X) && len(n.Args) == 1 && isConnParam(n.Args[0], pkgOf):
				r.flagIn(allowed, "wrap", r.enclosing(n.Pos()), n.Pos(), "own.Wrap of the connection parameter "+types.ExprString(n.Args[0])+": a function that adopts a connection takes an *own.Conn, and its caller passes c.Keep() (or annotate with // "+ownAnnotation+" <reason>)")
			case sel.Sel.Name == "AfterFunc" && (pkgOf(sel.X) == "context" || strings.HasSuffix(pkgOf(sel.X), "/"+joinedDir)):
				r.flagIn(allowed, "afterfunc", r.enclosing(n.Pos()), n.Pos(), "context.AfterFunc or joined.AfterFunc: a connection is stopped by own.Conn.Step or by Interrupt from a goroutine that selects on Done, not by a closure that closes it (or annotate with // "+ownAnnotation+" <reason>)")
			}
		case *ast.StructType:
			name := "-"
			if tn, ok := typeNames[n]; ok {
				name = tn
			}
			for _, fld := range n.Fields.List {
				if len(fld.Names) != 0 {
					continue // not embedded
				}
				if what := embeddedConn(fld.Type, pkgOf, connIfaces); what != "" {
					r.flagIn(allowed, "embed", name, fld.Pos(), name+" embeds "+what+": a connection is wrapped by own.Wrap and extended with OnClose, not by a type of its own (or annotate with // "+ownAnnotation+" <reason>)")
				}
			}
		}
		return true
	})
}

// embeddedConn names the connection type that an embedded field of type e
// is, or "".
func embeddedConn(e ast.Expr, pkgOf func(ast.Expr) string, ifaces map[string]bool) string {
	prefix := ""
	if star, ok := e.(*ast.StarExpr); ok {
		e, prefix = star.X, "*"
	}
	if id, ok := e.(*ast.Ident); ok && prefix == "" && ifaces[id.Name] {
		return id.Name + " (an interface that embeds net.Conn)"
	}
	sel, ok := e.(*ast.SelectorExpr)
	if !ok {
		return ""
	}
	pkg := pkgOf(sel.X)
	if embeddedConns[pkg][sel.Sel.Name] || strings.HasSuffix(pkg, "/"+ownDir) && sel.Sel.Name == "Conn" {
		return prefix + sel.X.(*ast.Ident).Name + "." + sel.Sel.Name
	}
	return ""
}

// connInterfaces are the names of the interface types declared in f that
// embed net.Conn, or another such interface of f.
func connInterfaces(f *ast.File, pkgOf func(ast.Expr) string) map[string]bool {
	out := map[string]bool{}
	for changed := true; changed; {
		changed = false
		ast.Inspect(f, func(n ast.Node) bool {
			ts, ok := n.(*ast.TypeSpec)
			if !ok || out[ts.Name.Name] {
				return true
			}
			it, ok := ts.Type.(*ast.InterfaceType)
			if !ok {
				return true
			}
			for _, m := range it.Methods.List {
				if len(m.Names) != 0 {
					continue
				}
				switch e := m.Type.(type) {
				case *ast.SelectorExpr:
					if pkgOf(e.X) == "net" && e.Sel.Name == "Conn" {
						out[ts.Name.Name], changed = true, true
					}
				case *ast.Ident:
					if out[e.Name] {
						out[ts.Name.Name], changed = true, true
					}
				}
			}
			return true
		})
	}
	return out
}

// connTypes are the types of a parameter that Wrap must not take over.
var connTypes = map[string]map[string]bool{
	"net":        {"Conn": true, "TCPConn": true, "UnixConn": true},
	"crypto/tls": {"Conn": true},
}

// isConnParam reports whether e is an identifier that names a parameter,
// result or receiver of type net.Conn, *net.TCPConn, *net.UnixConn or
// *tls.Conn, or a local variable that was assigned from one (x := c, or
// var x = c). Only a parameter has a field as its declaration, which is how
// a struct field (not in scope by name) and a local variable that holds a
// fresh connection are told apart from it.
func isConnParam(e ast.Expr, pkgOf func(ast.Expr) string) bool {
	return connParam(e, pkgOf, 0)
}

func connParam(e ast.Expr, pkgOf func(ast.Expr) string, depth int) bool {
	switch e := e.(type) {
	case *ast.ParenExpr:
		return connParam(e.X, pkgOf, depth)
	case *ast.TypeAssertExpr: // c.(*net.TCPConn) is still the caller's connection
		return e.Type != nil && connParam(e.X, pkgOf, depth)
	case *ast.CallExpr: // net.Conn(c), (*net.TCPConn)(c)
		if len(e.Args) == 1 && isConnType(e.Fun, pkgOf) {
			return connParam(e.Args[0], pkgOf, depth)
		}
		return false
	}
	id, ok := e.(*ast.Ident)
	if !ok || id.Obj == nil || id.Obj.Kind != ast.Var || depth > 8 {
		return false
	}
	switch d := id.Obj.Decl.(type) {
	case *ast.Field:
		return isConnType(d.Type, pkgOf)
	case *ast.AssignStmt:
		for i, l := range d.Lhs {
			if li, ok := l.(*ast.Ident); ok && li.Obj == id.Obj && len(d.Lhs) == len(d.Rhs) {
				return connParam(d.Rhs[i], pkgOf, depth+1)
			}
		}
	case *ast.ValueSpec:
		for i, n := range d.Names {
			if n.Obj == id.Obj && len(d.Values) == len(d.Names) {
				return connParam(d.Values[i], pkgOf, depth+1)
			}
		}
	}
	return false
}

// isConnType reports whether e names net.Conn, *net.TCPConn, *net.UnixConn or
// *tls.Conn (parenthesized, for a conversion).
func isConnType(e ast.Expr, pkgOf func(ast.Expr) string) bool {
	if p, ok := e.(*ast.ParenExpr); ok {
		e = p.X
	}
	if star, ok := e.(*ast.StarExpr); ok {
		e = star.X
	}
	sel, ok := e.(*ast.SelectorExpr)
	return ok && connTypes[pkgOf(sel.X)][sel.Sel.Name]
}

// notAConnTypes are the types that have a SetDeadline of their own and are
// not stream connections: a file, the two listeners that can time out
// Accept, and a datagram socket, which has no stream to own or to close
// twice.
var notAConnTypes = map[string]map[string]bool{
	"os":  {"File": true},
	"net": {"TCPListener": true, "UnixListener": true, "UDPConn": true},
}

// notAConnMakers are the functions whose first result is one of those.
var notAConnMakers = map[string]map[string]bool{
	"os":  {"Open": true, "OpenFile": true, "Create": true, "CreateTemp": true, "NewFile": true},
	"net": {"ListenTCP": true, "ListenUnix": true, "ListenUDP": true, "DialUDP": true},
}

// notAConn reports whether e, the receiver of a SetDeadline, is an *os.File
// or a listener: a variable declared with that type or made by one of the
// constructors above, or an expression asserted to that type
// (ln.(*net.TCPListener)). A function of the module's own that returns a
// listener (fsutil.ListenUnix) counts by its name. What the file cannot
// see, such as a struct field, is not exempt: annotate it.
func notAConn(e ast.Expr, pkgOf func(ast.Expr) string, depth int) bool {
	typeOK := func(typ ast.Expr) bool {
		if star, ok := typ.(*ast.StarExpr); ok {
			typ = star.X
		}
		sel, ok := typ.(*ast.SelectorExpr)
		return ok && notAConnTypes[pkgOf(sel.X)][sel.Sel.Name]
	}
	makerOK := func(x ast.Expr) bool {
		call, ok := x.(*ast.CallExpr)
		if !ok {
			return false
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return false
		}
		return notAConnMakers[pkgOf(sel.X)][sel.Sel.Name] || sel.Sel.Name == "ListenUnix"
	}
	switch e := e.(type) {
	case *ast.ParenExpr:
		return notAConn(e.X, pkgOf, depth)
	case *ast.TypeAssertExpr:
		return e.Type != nil && typeOK(e.Type)
	case *ast.Ident:
		if e.Obj == nil || e.Obj.Kind != ast.Var || depth > 8 {
			return false
		}
		switch d := e.Obj.Decl.(type) {
		case *ast.Field:
			return typeOK(d.Type)
		case *ast.ValueSpec:
			if d.Type != nil && typeOK(d.Type) {
				return true
			}
			for i, n := range d.Names {
				if n.Obj == e.Obj && i < len(d.Values) && len(d.Values) == len(d.Names) {
					return makerOK(d.Values[i]) || notAConn(d.Values[i], pkgOf, depth+1)
				}
				if n.Obj == e.Obj && len(d.Values) == 1 && i == 0 {
					return makerOK(d.Values[0])
				}
			}
		case *ast.AssignStmt:
			for i, l := range d.Lhs {
				if li, ok := l.(*ast.Ident); ok && li.Obj == e.Obj {
					if len(d.Lhs) == len(d.Rhs) {
						return makerOK(d.Rhs[i]) || notAConn(d.Rhs[i], pkgOf, depth+1)
					}
					if len(d.Rhs) == 1 && i == 0 {
						return makerOK(d.Rhs[0]) || notAConn(d.Rhs[0], pkgOf, depth+1)
					}
				}
			}
		}
	}
	return false
}
