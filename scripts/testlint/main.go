// Command testlint keeps tests from synchronising on the clock.
//
// In *_test.go files it refuses time.Sleep, time.After, time.NewTimer,
// time.Tick and time.Now().Add, because a wait that names a time is a flaky
// test waiting to happen. Tests wait on the exact condition they need with
// internal/testwait. The rare legitimate use (a fake program that must stay
// alive, a delay a test measures, a check that something does not happen)
// carries a line comment on the same line:
//
//	time.Sleep(50 * time.Millisecond) // testwait:ok the fake daemon must outlive the probe
//
// It also keeps production code on the file system primitives of
// internal/fsutil (see prod.go): no raw Unix listener, flock or LockFileEx,
// no os.Chtimes (it moves a file's change time, which every hash cache keys on),
// and no stat followed by a read of the same path, outside internal/fsutil,
// unless the line carries `// fsutil:ok <reason>`.
//
// No Go file may hold a "/tmp" string literal (or one starting with "/tmp/"):
// /tmp is tmpfs on many hosts and counts against memory caps, and a test or
// tool must use os.TempDir or t.TempDir so TMPDIR can move it. Where /tmp is
// the point (data, or a fallback directory) the line carries
// `// tmp:ok <reason>`.
//
// Run it from the repository root: go run ./scripts/testlint
package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// annotation is the marker that allows a flagged call; a reason must follow.
const annotation = "testwait:ok"

// tmpAnnotation allows a "/tmp" string literal.
const tmpAnnotation = "tmp:ok"

// skipDirs are directories whose Go files are never checked.
var skipDirs = []string{"internal/testwait"}

// banned are the time package functions that may not appear in tests
// unannotated.
var banned = map[string]bool{"Sleep": true, "After": true, "NewTimer": true, "Tick": true}

func main() {
	root := "."
	if len(os.Args) > 1 {
		root = os.Args[1]
	}
	problems, err := lint(root)
	if err != nil {
		fmt.Fprintln(os.Stderr, "testlint:", err)
		os.Exit(2)
	}
	for _, p := range problems {
		fmt.Println(p)
	}
	if len(problems) > 0 {
		fmt.Fprintf(os.Stderr, "testlint: %d problem(s). A time wait in a test: wait on the condition with internal/testwait, or add `// %s <reason>` on the line. A raw file system call in production code: use internal/fsutil, or add `// %s <reason>` on the line\n", len(problems), annotation, fsutilAnnotation)
		os.Exit(1)
	}
}

// lint checks every *_test.go file under root and returns "file:line: ..."
// problems in path order.
func lint(root string) ([]string, error) {
	var problems []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, path)
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			name := d.Name()
			if name == "testdata" || name == ".git" || name == "vendor" || (rel != "." && strings.HasPrefix(name, ".")) {
				return filepath.SkipDir
			}
			if slices.Contains(skipDirs, rel) {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasSuffix(path, ".go") {
			found, err := checkTmp(path)
			if err != nil {
				return err
			}
			problems = append(problems, found...)
		}
		if strings.HasSuffix(path, ".go") && !strings.HasSuffix(path, "_test.go") {
			found, err := checkProdFile(path, rel)
			problems = append(problems, found...)
			return err
		}
		if !strings.HasSuffix(path, "_test.go") {
			return nil
		}
		found, err := checkFile(path)
		if err != nil {
			return err
		}
		problems = append(problems, found...)
		return nil
	})
	return problems, err
}

func checkFile(path string) ([]string, error) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, path, nil, parser.ParseComments)
	if err != nil {
		return nil, err
	}
	return check(fset, f), nil
}

// check returns the unannotated banned calls of f.
func check(fset *token.FileSet, f *ast.File) []string {
	timeName := ""
	for _, imp := range f.Imports {
		if imp.Path.Value != `"time"` {
			continue
		}
		timeName = "time"
		if imp.Name != nil {
			timeName = imp.Name.Name
		}
	}
	if timeName == "" || timeName == "_" || timeName == "." {
		return nil
	}
	allowed := allowedLines(fset, f, annotation)
	var out []string
	flag := func(pos token.Pos, what string) {
		p := fset.Position(pos)
		if !allowed[p.Line] {
			out = append(out, fmt.Sprintf("%s:%d: %s", p.Filename, p.Line, what))
		}
	}
	isTime := func(e ast.Expr) bool {
		id, ok := e.(*ast.Ident)
		return ok && id.Name == timeName && id.Obj == nil
	}
	ast.Inspect(f, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		if isTime(sel.X) && banned[sel.Sel.Name] {
			flag(call.Pos(), "time."+sel.Sel.Name+"(")
			return true
		}
		// time.Now().Add(
		if sel.Sel.Name == "Add" {
			if inner, ok := sel.X.(*ast.CallExpr); ok {
				if isel, ok := inner.Fun.(*ast.SelectorExpr); ok && isTime(isel.X) && isel.Sel.Name == "Now" {
					flag(call.Pos(), "time.Now().Add(")
				}
			}
		}
		return true
	})
	return out
}

// allowedLines are the lines of f that carry a line comment (or a block
// comment ending on the line) starting with marker and followed by a
// non-empty reason.
func allowedLines(fset *token.FileSet, f *ast.File, marker string) map[int]bool {
	allowed := map[int]bool{}
	for _, cg := range f.Comments {
		for _, c := range cg.List {
			text := strings.TrimSpace(strings.TrimPrefix(strings.TrimPrefix(c.Text, "//"), "/*"))
			text = strings.TrimSpace(strings.TrimSuffix(text, "*/"))
			if reason, ok := strings.CutPrefix(text, marker); ok && strings.TrimSpace(reason) != "" && (reason[0] == ' ' || reason[0] == '\t') {
				allowed[fset.Position(c.Pos()).Line] = true
			}
		}
	}
	return allowed
}

// checkTmp returns the unannotated "/tmp" string literals of a Go file.
func checkTmp(path string) ([]string, error) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, path, nil, parser.ParseComments)
	if err != nil {
		return nil, err
	}
	allowed := allowedLines(fset, f, tmpAnnotation)
	var out []string
	ast.Inspect(f, func(n ast.Node) bool {
		lit, ok := n.(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			return true
		}
		v, err := strconv.Unquote(lit.Value)
		if err != nil || (v != "/tmp" && !strings.HasPrefix(v, "/tmp/")) { // tmp:ok the rule's own pattern
			return true
		}
		if p := fset.Position(lit.Pos()); !allowed[p.Line] {
			out = append(out, fmt.Sprintf("%s:%d: %q: use os.TempDir or t.TempDir, or annotate `// %s <reason>`", p.Filename, p.Line, v, tmpAnnotation))
		}
		return true
	})
	return out, nil
}
