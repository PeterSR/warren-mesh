// Command testlint keeps tests from synchronising on the clock.
//
// In *_test.go files it refuses time.Sleep, time.After, time.NewTimer,
// time.Tick and time.Now().Add, because a wait that names a time is a flaky
// test waiting to happen. Tests wait on the exact condition they need with
// sdk/go/testkit/testwait. The rare legitimate use (a fake program that must stay
// alive, a delay a test measures, a check that something does not happen)
// carries a line comment on the same line:
//
//	time.Sleep(50 * time.Millisecond) // testwait:ok the fake daemon must outlive the probe
//
// It also keeps production code on the file system primitives of
// sdk/go/lib/fsutil (see prod.go): no raw Unix listener, flock or LockFileEx,
// no os.Chtimes (it moves a file's change time, which every hash cache keys on),
// and no stat followed by a read of the same path, outside sdk/go/lib/fsutil,
// unless the line carries `// fsutil:ok <reason>`.
//
// No Go file may hold a "/tmp" string literal (or one starting with "/tmp/"):
// /tmp is tmpfs on many hosts and counts against memory caps, and a test or
// tool must use os.TempDir or t.TempDir so TMPDIR can move it. Where /tmp is
// the point (data, or a fallback directory) the line carries
// `// tmp:ok <reason>`.
//
// A test must not hand its *testing.T to another goroutine either (rule
// testgo, see testgo.go): a helper that fails the test from there ends the
// wrong goroutine and, once the test has returned, panics. Send the result
// on a channel and assert in the test's own goroutine.
//
// Production code under internal/, sdk/go/ and cmd/warren keeps connections on
// the one owner of sdk/go/lib/own (rules deadline, afterfunc and embed, see
// conn.go): no deadline set on a connection but by own.Conn.Step, no
// context.AfterFunc that stops one, no struct that embeds one. The rare
// legitimate use carries `// own:ok <reason>` on the line.
//
// Some rules start from a baseline (see baseline.go): the sites that existed
// when the rule was added are listed in scripts/testlint/baseline.txt, one
// line per rule, file and function with a count. The tree stays green, a new
// site fails, and so does a count that is too high: the file only shrinks.
//
// Run it from the repository root:
//
//	go run ./scripts/testlint                    check
//	go run ./scripts/testlint -print-baseline    print today's baselined sites
//	go run ./scripts/testlint -since origin/main fail if the baseline grew
package main

import (
	"flag"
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
var skipDirs = []string{"sdk/go/testkit/testwait"}

// banned are the time package functions that may not appear in tests
// unannotated.
var banned = map[string]bool{"Sleep": true, "After": true, "NewTimer": true, "Tick": true}

func main() {
	printBaseline := flag.Bool("print-baseline", false, "print the baselined sites that exist now, in the baseline's format, and exit")
	since := flag.String("since", "", "fail if the baseline has a new site, or a higher count at one, than at this git revision, for the sites that a commit since names in a lint-baseline trailer")
	flag.Parse()
	root := "."
	if flag.NArg() > 0 {
		root = flag.Arg(0)
	}
	if *printBaseline {
		found, err := scan(root)
		if err != nil {
			fmt.Fprintln(os.Stderr, "testlint:", err)
			os.Exit(2)
		}
		fmt.Print(formatBaseline(found))
		return
	}
	if *since != "" {
		grew, err := baselineGrew(root, *since)
		if err != nil {
			fmt.Fprintln(os.Stderr, "testlint:", err)
			os.Exit(2)
		}
		for _, p := range grew {
			fmt.Println(p)
		}
		if len(grew) > 0 {
			fmt.Fprintf(os.Stderr, "testlint: the baseline grew. It only shrinks: fix the new site, or, for a renamed function or an exception argued for in review, put a `lint-baseline: <rule> <file>:<function>...` trailer, naming the sites, on a commit of the change\n")
			os.Exit(1)
		}
		return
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
		fmt.Fprintf(os.Stderr, "testlint: %d problem(s). A time wait in a test: wait on the condition with sdk/go/testkit/testwait, or add `// %s <reason>` on the line. A raw file system call in production code: use sdk/go/lib/fsutil, or add `// %s <reason>` on the line. A test goroutine that uses the test's t: send the result on a channel and assert in the test goroutine. A connection deadline, context.AfterFunc or embedded connection: see the Connections section of CONTRIBUTING.md, or add `// %s <reason>` on the line\n", len(problems), annotation, fsutilAnnotation, ownAnnotation)
		os.Exit(1)
	}
}

// lint checks every Go file under root and returns "file:line: ..." problems
// in path order: the findings of rules that have no baseline, and those of
// baselined rules that the baseline does not allow.
func lint(root string) ([]string, error) {
	found, err := scan(root)
	if err != nil {
		return nil, err
	}
	base, err := readBaseline(filepath.Join(root, baselineFile))
	if err != nil {
		return nil, err
	}
	return applyBaseline(found, base, baselineFile), nil
}

// scan returns every finding of every rule under root, annotated ones left
// out, in path order.
func scan(root string) ([]finding, error) {
	var found []finding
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
		if !strings.HasSuffix(path, ".go") {
			return nil
		}
		tmp, err := checkTmp(path, rel)
		if err != nil {
			return err
		}
		found = append(found, tmp...)
		var fs []finding
		if strings.HasSuffix(path, "_test.go") {
			fs, err = checkFile(path, rel)
		} else {
			fs, err = checkProdFile(path, rel)
		}
		found = append(found, fs...)
		return err
	})
	return found, err
}

func checkFile(path, rel string) ([]finding, error) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, path, nil, parser.ParseComments)
	if err != nil {
		return nil, err
	}
	return check(fset, f, rel), nil
}

// check returns the unannotated findings of the test file f: banned time
// calls, and uses of the test's t by another goroutine.
func check(fset *token.FileSet, f *ast.File, rel string) []finding {
	allowed := allowedLines(fset, f, annotation)
	r := newReporter(fset, f, rel, allowed)
	checkTimeCalls(r, f)
	checkTestGoroutines(r, f)
	return r.found
}

func checkTimeCalls(r *reporter, f *ast.File) {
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
		return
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
			r.flag("time", call.Pos(), "time."+sel.Sel.Name+"(")
			return true
		}
		// time.Now().Add(
		if sel.Sel.Name == "Add" {
			if inner, ok := sel.X.(*ast.CallExpr); ok {
				if isel, ok := inner.Fun.(*ast.SelectorExpr); ok && isTime(isel.X) && isel.Sel.Name == "Now" {
					r.flag("time", call.Pos(), "time.Now().Add(")
				}
			}
		}
		return true
	})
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
func checkTmp(path, rel string) ([]finding, error) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, path, nil, parser.ParseComments)
	if err != nil {
		return nil, err
	}
	allowed := allowedLines(fset, f, tmpAnnotation)
	var out []finding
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
			out = append(out, finding{rule: "tmp", pos: fmt.Sprintf("%s:%d", p.Filename, p.Line), file: rel, fn: "-", msg: fmt.Sprintf("%q: use os.TempDir or t.TempDir, or annotate `// %s <reason>`", v, tmpAnnotation)})
		}
		return true
	})
	return out, nil
}
