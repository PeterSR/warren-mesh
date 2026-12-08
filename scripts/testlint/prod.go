package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"slices"
	"strconv"
	"strings"
)

// fsutilAnnotation allows a flagged call in production code; a reason must
// follow.
const fsutilAnnotation = "fsutil:ok"

// termsafeAnnotation allows a flagged print in cmd/warren; a reason must
// follow.
const termsafeAnnotation = "termsafe:ok"

// outputLayerFile is the one file of cmd/warren that writes JSON and YAML of
// an API response.
const outputLayerFile = "render.go"

// The outputlayer rule is a guardrail on the shape of the output, not a proof
// of its safety, and it is syntactic (the lint loads no type information). It
// sees renderJSON, toYAML, json.MarshalIndent and yaml.Marshal called by name,
// and a `do`, `call` or `open` selector on a bare identifier, called or taken
// as a value. It does not see a method expression ((*client).do), a nested
// receiver (h.ctl.do), a call on a call result or an index (getc().call),
// json.Marshal followed by a print, json or yaml encoders, or a function value
// of renderJSON or toYAML. Terminal safety does not rest on it: everything the
// CLI writes goes through termOut, termErr, outf and outln, which clean what
// they write, and the termsafe rule keeps the direct prints out.
//
// outputAnnotation allows a command in cmd/warren to call the control API
// itself (client.do or client.call) rather than through client.show; a reason
// must follow: it says that the command shows none of the answer, or shows it
// by its own rules that clean it.
const outputAnnotation = "output:ok"

// prodSkipDirs are the directories that may make the raw calls: the
// primitives themselves and the repository's own tooling.
var prodSkipDirs = []string{"sdk/go/lib/fsutil", "scripts"}

// handoverDir is the one package that may take a descriptor off a socket: a
// descriptor that arrives by recvmsg must be counted, limited and closed in
// one place, whatever the system does with a message that does not fit.
const handoverDir = "sdk/go/lib/handover"

// inetNetworks are the network names that never make a Unix socket. A
// listener whose network is anything else, or is not a string literal (or a
// constant of the file that is one), is flagged.
var inetNetworks = map[string]bool{"tcp": true, "tcp4": true, "tcp6": true, "udp": true, "udp4": true, "udp6": true}

// inDirs reports whether rel is one of dirs or below one.
func inDirs(rel string, dirs []string) bool {
	for _, dir := range dirs {
		if rel == dir || strings.HasPrefix(rel, dir+"/") {
			return true
		}
	}
	return false
}

// importPaths maps the name each import of f is known by to its path.
func importPaths(f *ast.File) map[string]string {
	out := map[string]string{}
	for _, imp := range f.Imports {
		path := strings.Trim(imp.Path.Value, "\"`")
		name := path[strings.LastIndex(path, "/")+1:]
		if rest, ok := strings.CutSuffix(path, "/"+name); ok && len(name) > 1 && name[0] == 'v' && strings.Trim(name[1:], "0123456789") == "" {
			// a major version suffix is not the package's name
			name = rest[strings.LastIndex(rest, "/")+1:]
		}
		if imp.Name != nil {
			name = imp.Name.Name
		}
		if name != "_" && name != "." {
			out[name] = path
		}
	}
	return out
}

// stringConsts maps the constants of f that are string literals to their
// value: the network argument of a listener may name one.
func stringConsts(f *ast.File) map[string]string {
	out := map[string]string{}
	ast.Inspect(f, func(n ast.Node) bool {
		vs, ok := n.(*ast.ValueSpec)
		if !ok {
			return true
		}
		for i, id := range vs.Names {
			if i >= len(vs.Values) {
				break
			}
			if lit, ok := vs.Values[i].(*ast.BasicLit); ok && lit.Kind == token.STRING {
				if v, err := strconv.Unquote(lit.Value); err == nil {
					out[id.Name] = v
				}
			}
		}
		return true
	})
	return out
}

// checkProdFile returns the unannotated raw file system calls of a
// production (non-test) file at rel: a descriptor taken off a socket
// (ReadMsgUnix, Recvmsg, ParseSocketControlMessage or ParseUnixRights)
// outside sdk/go/lib/handover, which owns it, a Unix listener not made by
// fsutil.ListenUnix (a client that sees the path may be refused, a close may
// unlink a newer socket), flock or LockFileEx not through fsutil.Lock (each
// site grows its own wait loop; flock and fcntl locks are found through the
// import path, so an import alias does not hide them), and an os.Stat or
// os.Lstat of a path that the same function then reads with os.ReadFile or
// opens with os.Open (the path may be replaced in between: use
// fsutil.ReadSmall). A listener whose network is not a string literal (or a
// constant of the file) naming tcp or udp is flagged: it may be a Unix
// socket. os.Chtimes is flagged too: stamping a file moves its change time,
// and fsutil.SHA256FileCached keys its sums by that, so one stamp makes every
// process on the host hash the file again.
func checkProdFile(path, rel string) ([]finding, error) {
	fsutilScope := !inDirs(rel, prodSkipDirs)
	connScope := inConnectionScope(rel)
	if !fsutilScope && !connScope {
		return nil, nil
	}
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, path, nil, parser.ParseComments)
	if err != nil {
		return nil, err
	}
	inHandover := rel == handoverDir || strings.HasPrefix(rel, handoverDir+"/")
	r := newReporter(fset, f, rel, allowedLines(fset, f, fsutilAnnotation))
	termAllowed := allowedLines(fset, f, termsafeAnnotation)
	inCLI := rel == "cmd/warren" || strings.HasPrefix(rel, "cmd/warren/")
	inOutputLayer := rel == "cmd/warren/"+outputLayerFile
	outputAllowed := allowedLines(fset, f, outputAnnotation)
	// flagHard is a finding no annotation silences: what the rule protects
	// has one owner, and a reason written at the call site cannot change that.
	flagHard := func(pos token.Pos, what string) {
		r.flagIn(nil, "fsutil", r.enclosing(pos), pos, what+" (not suppressible: only sdk/go/lib/handover may do this)")
	}
	flag := func(pos token.Pos, what string) {
		r.flag("fsutil", pos, fmt.Sprintf("%s (use sdk/go/lib/fsutil, or annotate with // %s <reason>)", what, fsutilAnnotation))
	}
	imports := importPaths(f)
	consts := stringConsts(f)
	// inCore is Warren's own code, which reads sockets a plugin or a client
	// can attach descriptors to. The plugins can import sdk/go/lib/fsutil
	// like any other module, and may also annotate a call and say how the
	// connection is guarded.
	inCore := strings.HasPrefix(rel, "internal/") || strings.HasPrefix(rel, "sdk/go/") || strings.HasPrefix(rel, "cmd/") || strings.HasPrefix(rel, "plugins/")
	// unixDial reports whether call dials a network that is literally unix:
	// net.Dial and net.DialTimeout, a Dialer's Dial (network first) or its
	// DialContext (network second), or is net.DialUnix, which is always one.
	// net.FileConn makes a connection of whatever socket it is given, a unix
	// one included, so it counts too.
	unixDial := func(call *ast.CallExpr, pkg, name string) bool {
		idx := -1
		switch {
		case pkg == "net" && (name == "DialUnix" || name == "FileConn"):
			return true
		case pkg == "net" && (name == "Dial" || name == "DialTimeout"), pkg == "" && name == "Dial":
			idx = 0
		case pkg == "" && name == "DialContext":
			idx = 1
		}
		if idx < 0 || len(call.Args) <= idx {
			return false
		}
		var v string
		switch a := call.Args[idx].(type) {
		case *ast.BasicLit:
			v, _ = strconv.Unquote(a.Value)
		case *ast.Ident:
			v = consts[a.Name]
		}
		return v == "unix" || v == "unixpacket"
	}
	// pkgCall returns the import path of the package a call is made on
	// ("" for a method or a function of this package) and the called name.
	pkgCall := func(call *ast.CallExpr) (pkg, name string) {
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return "", ""
		}
		if id, ok := sel.X.(*ast.Ident); ok && id.Obj == nil {
			return imports[id.Name], sel.Sel.Name
		}
		return "", sel.Sel.Name
	}
	// inetNetwork reports whether arg is a string literal (or a constant
	// that is one) naming a TCP or UDP network.
	inetNetwork := func(arg ast.Expr) bool {
		var v string
		switch a := arg.(type) {
		case *ast.BasicLit:
			if a.Kind != token.STRING {
				return false
			}
			v, _ = strconv.Unquote(a.Value)
		case *ast.Ident:
			c, ok := consts[a.Name]
			if !ok {
				return false
			}
			v = c
		default:
			return false
		}
		return inetNetworks[v]
	}
	termFlag := func(pos token.Pos, what string) {
		r.flagIn(termAllowed, "termsafe", r.enclosing(pos), pos, fmt.Sprintf("%s: text that can come from another host may reach the terminal (print through the output helpers in cmd/warren/out.go, clean it with internal/termsafe, or annotate with // %s <reason>)", what, termsafeAnnotation))
	}
	if connScope {
		checkConnections(r, f, allowedLines(fset, f, ownAnnotation))
	}
	if !fsutilScope {
		return r.found, nil
	}
	ast.Inspect(f, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.CallExpr:
			pkg, name := pkgCall(n)
			local := "" // the name of a function of this package that is called
			if id, ok := n.Fun.(*ast.Ident); ok {
				local = id.Name
			}
			switch {
			case pkg == "net" && (name == "ListenUnix" || name == "ListenUnixgram"):
				flag(n.Pos(), "net."+name+": a raw Unix listener")
			case (name == "Listen" || name == "ListenPacket") && (pkg == "net" || pkg == "crypto/tls" || (pkg == "" && len(n.Args) == 3)):
				// net.Listen(network, addr), tls.Listen(network, addr, cfg),
				// and the method ListenConfig.Listen(ctx, network, addr).
				network := 0
				if pkg == "" {
					network = 1
				}
				if len(n.Args) > network && !inetNetwork(n.Args[network]) {
					flag(n.Pos(), name+" with a network that is not a literal tcp or udp one: a raw Unix listener")
				}
			case !inHandover && (name == "ReadMsgUnix" || ((pkg == "syscall" || pkg == "golang.org/x/sys/unix") && (name == "Recvmsg" || name == "RecvmsgBuffers" || name == "ParseSocketControlMessage" || name == "ParseUnixRights"))):
				flagHard(n.Pos(), name+": a descriptor is taken off a socket only by sdk/go/lib/handover.Receive")
			case inCore && !(inHandover && name == "FileConn") && unixDial(n, pkg, name):
				flag(n.Pos(), name+" of a unix socket, or of a descriptor that may be one: a plain read on macOS keeps the descriptors the peer attaches, so Warren reads every unix connection through fsutil.DialUnix or fsutil.ListenUnix")
			case inCLI && !inOutputLayer && ((local == "renderJSON" || local == "toYAML") || (pkg == "go.yaml.in/yaml/v3" && name == "Marshal") || (pkg == "encoding/json" && name == "MarshalIndent")):
				// What a command shows of an API response is the output
				// layer's: JSON and YAML are written once, from the raw
				// response, and a command gives it a text renderer.
				r.flagIn(nil, "outputlayer", r.enclosing(n.Pos()), n.Pos(), fmt.Sprintf("%s: JSON or YAML of an API response written outside %s (give the command a view in cmd/warren/views.go; not suppressible)", types.ExprString(n.Fun), outputLayerFile))
			case inCLI && ((pkg == "encoding/json" && name == "MarshalIndent") || (pkg == "fmt" && (name == "Print" || name == "Printf" || name == "Println"))):
				// JSON from a remote host, or text printed straight past
				// the CLI's output helpers (outf, outln, termOut, termErr),
				// is text another host chose: it goes through
				// internal/termsafe before the terminal, or says why not.
				termFlag(n.Pos(), types.ExprString(n.Fun))
			case pkg == "os" && name == "Chtimes":
				flag(n.Pos(), "os.Chtimes: it changes the file's change time, which invalidates every hash cache keyed by it (use of a content-addressed file belongs in an index, not its timestamps)")
			case (pkg == "syscall" || pkg == "golang.org/x/sys/unix") && (name == "Flock" || name == "FcntlFlock"):
				flag(n.Pos(), name+": a raw file lock")
			case (pkg == "golang.org/x/sys/windows" || pkg == "syscall") && name == "LockFileEx":
				flag(n.Pos(), name+": a raw file lock")
			}
		case *ast.SelectorExpr:
			// client.do, client.call and client.open, called or taken as a
			// method value: a command that makes its own call can print its
			// own text of the answer, with lines another host chose.
			if id, ok := n.X.(*ast.Ident); ok && inCLI && !inOutputLayer && imports[id.Name] == "" && (n.Sel.Name == "do" || n.Sel.Name == "call" || n.Sel.Name == "open") {
				r.flagIn(outputAllowed, "outputlayer", r.enclosing(n.Pos()), n.Pos(), fmt.Sprintf("%s: a control API call outside client.show, whose answer a command may print its own way (show it through a view in cmd/warren/views.go, or annotate with // %s <reason>)", types.ExprString(n), outputAnnotation))
			}
			// os.Stdout and os.Stderr, however used (written to, passed to
			// fmt.Fprint*, io.Copy or a logger): the CLI prints through
			// termOut, termErr, outf and outln, which clean what they write.
			if id, ok := n.X.(*ast.Ident); ok && inCLI && id.Obj == nil && imports[id.Name] == "os" && (n.Sel.Name == "Stdout" || n.Sel.Name == "Stderr") {
				termFlag(n.Pos(), "os."+n.Sel.Name)
			}
		case *ast.FuncDecl:
			if n.Body == nil {
				return true
			}
			statted := map[string]bool{}
			ast.Inspect(n.Body, func(m ast.Node) bool {
				call, ok := m.(*ast.CallExpr)
				if !ok || len(call.Args) == 0 {
					return true
				}
				if pkg, name := pkgCall(call); pkg == "os" && (name == "Stat" || name == "Lstat") {
					statted[types.ExprString(call.Args[0])] = true
				}
				return true
			})
			ast.Inspect(n.Body, func(m ast.Node) bool {
				call, ok := m.(*ast.CallExpr)
				if !ok || len(call.Args) == 0 {
					return true
				}
				if pkg, name := pkgCall(call); pkg == "os" && (name == "ReadFile" || name == "Open" || name == "OpenFile") && statted[types.ExprString(call.Args[0])] {
					flag(call.Pos(), "os."+name+" of a path the function also stats: the path can change in between")
				}
				return true
			})
		}
		return true
	})
	slices.SortFunc(r.found, func(a, b finding) int { return strings.Compare(a.pos+": "+a.msg, b.pos+": "+b.msg) }) // as text, as it always was
	return r.found, nil
}
