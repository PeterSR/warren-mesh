package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

type options struct{ race bool }

// verdict is what a test did without the fix.
type verdict int

const (
	fails   verdict = iota
	noBuild         // the test's package does not compile without the fix
	passes
	skipped
	notRun
	broken // fails, or does not build, even with the fix in place
)

func (v verdict) String() string {
	return [...]string{
		"FAILS without the fix (needs it)",
		"DOES NOT BUILD without the fix (needs it, but only for a name the fix adds: not shown to fail)",
		"PASSES without the fix (does not need it)",
		"SKIPPED without the fix (proves nothing either way)",
		"DID NOT RUN",
		"IS BROKEN: it fails even with the fix in place, so what it shows without the fix means nothing",
	}[v]
}

type testResult struct {
	pkg, name string
	verdict   verdict
	note      string
}

type result struct {
	commit, parent string
	reverted       []string // non-test .go files put back to the parent's version
	removed        []string // ... added by the commit and removed
	tests          []testResult
}

// bad reports whether a test passes without the fix, did not run or is broken
// (it fails with the fix too), or there was nothing to show. A skipped test (a test for another platform, say) is
// reported, and is not bad by itself, but a commit whose tests were all
// skipped has shown nothing.
func (r result) bad() bool {
	if len(r.reverted)+len(r.removed) == 0 || len(r.tests) == 0 {
		return true
	}
	needs := false
	for _, t := range r.tests {
		switch t.verdict {
		case passes, notRun, broken:
			return true
		case fails, noBuild:
			needs = true
		}
	}
	return !needs
}

func (r result) report() string {
	var b strings.Builder
	fmt.Fprintf(&b, "fixcheck %s (parent %s)\n", short(r.commit), short(r.parent))
	if len(r.reverted)+len(r.removed) == 0 {
		b.WriteString("the commit changes no non-test .go file, so there is no fix to take away\n")
	}
	for _, f := range r.reverted {
		fmt.Fprintf(&b, "  parent's version restored: %s\n", f)
	}
	for _, f := range r.removed {
		fmt.Fprintf(&b, "  removed (added by the commit): %s\n", f)
	}
	if len(r.tests) == 0 {
		b.WriteString("the commit adds or changes no Test or Fuzz function\n")
	}
	for _, t := range r.tests {
		fmt.Fprintf(&b, "%s: %s %s", t.pkg, t.name, t.verdict)
		if t.note != "" {
			fmt.Fprintf(&b, " [%s]", t.note)
		}
		b.WriteString("\n")
	}
	return b.String()
}

func short(rev string) string {
	if len(rev) > 12 {
		return rev[:12]
	}
	return rev
}

// git runs git in dir and returns its output.
func git(ctx context.Context, dir string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", dir}, args...)...)
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(errb.String()))
	}
	return out.String(), nil
}

func repoRoot(ctx context.Context, dir string) (string, error) {
	out, err := git(ctx, dir, "rev-parse", "--show-toplevel")
	return strings.TrimSpace(out), err
}

// change is one file of the commit's diff.
type change struct {
	status   byte // A, M, D, R
	old, new string
}

func changes(ctx context.Context, repo, parent, commit string) ([]change, error) {
	out, err := git(ctx, repo, "diff", "--name-status", "-M", "-z", parent, commit)
	if err != nil {
		return nil, err
	}
	fields := strings.Split(strings.TrimRight(out, "\x00"), "\x00")
	var cs []change
	for i := 0; i < len(fields) && fields[i] != ""; {
		if fields[i][0] == 'R' {
			if i+2 >= len(fields) {
				return nil, errors.New("unexpected git diff output")
			}
			cs = append(cs, change{status: 'R', old: fields[i+1], new: fields[i+2]})
			i += 3
			continue
		}
		if i+1 >= len(fields) {
			return nil, errors.New("unexpected git diff output")
		}
		cs = append(cs, change{status: fields[i][0], old: fields[i+1], new: fields[i+1]})
		i += 2
	}
	return cs, nil
}

// isProd reports whether p is a non-test Go source file whose parent version
// the check puts back. Files under testdata are data of the tests, and so
// are the files of a package that layers.txt marks test-only (a test kit
// whose change is part of the test, not of the fix); testOnly says which
// directories those are.
func isProd(p string, testOnly func(dir string) bool) bool {
	return strings.HasSuffix(p, ".go") && !strings.HasSuffix(p, "_test.go") && !slices.Contains(strings.Split(p, "/"), "testdata") && !testOnly(path.Dir(p))
}

// layersFile is where the package layers are, in the commit's tree.
const layersFile = "scripts/layerlint/layers.txt"

// testOnlyDirs returns the function that says whether a package directory
// is marked test-only in the commit's layers.txt. A key ending in /... places
// a subtree and the longest key wins, as in layerlint. A commit without the
// file has no such directories.
func testOnlyDirs(ctx context.Context, repo, commit string) func(string) bool {
	src, err := git(ctx, repo, "show", commit+":"+layersFile)
	if err != nil {
		return func(string) bool { return false }
	}
	layers := map[string]string{}
	for _, line := range strings.Split(src, "\n") {
		if i := strings.Index(line, "#"); i >= 0 {
			line = line[:i]
		}
		if f := strings.Fields(line); len(f) == 2 {
			layers[f[0]] = f[1]
		}
	}
	return func(dir string) bool {
		best, layer := -1, ""
		for key, l := range layers {
			prefix, tree := strings.CutSuffix(key, "/...")
			if (key == dir || tree && (dir == prefix || strings.HasPrefix(dir, prefix+"/"))) && len(key) > best {
				best, layer = len(key), l
			}
		}
		return layer == "test-only"
	}
}

func isTest(p string) bool {
	return strings.HasSuffix(p, "_test.go") && !slices.Contains(strings.Split(p, "/"), "testdata")
}

var hunkRe = regexp.MustCompile(`^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@`)

// changedLines is the line ranges (first, last) of file the commit added or
// changed, nil with whole true for a file the commit added.
func changedLines(ctx context.Context, repo, parent, commit, oldPath, newPath string) ([][2]int, error) {
	out, err := git(ctx, repo, "diff", "-U0", "-M", parent, commit, "--", oldPath, newPath)
	if err != nil {
		return nil, err
	}
	var rs [][2]int
	for _, line := range strings.Split(out, "\n") {
		m := hunkRe.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		first, _ := strconv.Atoi(m[1])
		n := 1
		if m[2] != "" {
			n, _ = strconv.Atoi(m[2])
		}
		if n > 0 {
			rs = append(rs, [2]int{first, first + n - 1})
		}
	}
	return rs, nil
}

// testFunc is a Test or Fuzz function of the commit's tree. Benchmarks are
// ignored: they measure and do not assert.
type testFunc struct {
	name       string
	first, end int // lines
}

func isTestName(name string) (kind string, ok bool) {
	for _, k := range []string{"Test", "Fuzz"} {
		if rest, found := strings.CutPrefix(name, k); found {
			r, _ := utf8.DecodeRuneInString(rest)
			if rest == "" || !unicode.IsLower(r) {
				return k, true
			}
		}
	}
	return "", false
}

func testFuncs(src []byte, name string) ([]testFunc, error) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, name, src, parser.ParseComments)
	if err != nil {
		return nil, err
	}
	var out []testFunc
	for _, d := range f.Decls {
		fd, ok := d.(*ast.FuncDecl)
		if !ok || fd.Recv != nil {
			continue
		}
		if _, ok := isTestName(fd.Name.Name); !ok || fd.Name.Name == "TestMain" {
			continue // TestMain runs the tests; it is not one
		}
		first := fset.Position(fd.Pos()).Line
		if fd.Doc != nil {
			first = fset.Position(fd.Doc.Pos()).Line
		}
		out = append(out, testFunc{fd.Name.Name, first, fset.Position(fd.End()).Line})
	}
	return out, nil
}

// otherPlatform is the note of a test in a file that this platform does not build.
const otherPlatform = "its file is built for another platform"

// builtHere reports whether the file name with content src is part of a
// build on this platform: its name (_windows_test.go) and its constraints
// (//go:build) both match.
func builtHere(name string, src string) bool {
	ctxt := build.Default
	ctxt.OpenFile = func(string) (io.ReadCloser, error) { return io.NopCloser(strings.NewReader(src)), nil }
	ok, err := ctxt.MatchFile(path.Dir(name), path.Base(name))
	return err != nil || ok // a file that cannot be read for its constraints is run, and fails there if it must
}

// selected returns, per package directory, the test functions the commit
// added or changed that this platform builds, and apart from them the ones
// in files built for another platform: those cannot run here, so they show
// nothing either way, and must not be taken for tests that fail with the fix.
func selected(ctx context.Context, repo, parent, commit string, cs []change) (map[string][]string, []testResult, error) {
	out := map[string][]string{}
	var other []testResult
	for _, c := range cs {
		if c.status == 'D' || !isTest(c.new) {
			continue
		}
		src, err := git(ctx, repo, "show", commit+":"+c.new)
		if err != nil {
			return nil, nil, err
		}
		funcs, err := testFuncs([]byte(src), c.new)
		if err != nil {
			return nil, nil, err
		}
		var ranges [][2]int
		whole := c.status == 'A'
		if !whole {
			if ranges, err = changedLines(ctx, repo, parent, commit, c.old, c.new); err != nil {
				return nil, nil, err
			}
		}
		here := builtHere(c.new, src)
		dir := path.Dir(c.new)
		for _, fn := range funcs {
			touched := whole
			for _, r := range ranges {
				if r[0] <= fn.end && fn.first <= r[1] {
					touched = true
				}
			}
			if !touched {
				continue
			}
			if !here {
				other = append(other, testResult{pkg: dir, name: fn.name, verdict: skipped, note: otherPlatform})
			} else if !slices.Contains(out[dir], fn.name) {
				out[dir] = append(out[dir], fn.name)
			}
		}
	}
	for _, names := range out {
		slices.Sort(names)
	}
	slices.SortFunc(other, func(a, b testResult) int {
		return strings.Compare(a.pkg+"."+a.name, b.pkg+"."+b.name)
	})
	return out, other, nil
}

func check(ctx context.Context, repo, commit string, opt options) (result, error) {
	var res result
	full, err := git(ctx, repo, "rev-parse", "--verify", commit+"^{commit}")
	if err != nil {
		return res, err
	}
	res.commit = strings.TrimSpace(full)
	parent, err := git(ctx, repo, "rev-parse", "--verify", res.commit+"^")
	if err != nil {
		return res, fmt.Errorf("%s has no parent: %w", commit, err)
	}
	res.parent = strings.TrimSpace(parent)
	cs, err := changes(ctx, repo, res.parent, res.commit)
	if err != nil {
		return res, err
	}
	testOnly := testOnlyDirs(ctx, repo, res.commit)
	prod := func(p string) bool { return isProd(p, testOnly) }
	var restore, remove []string
	for _, c := range cs {
		switch {
		case c.status == 'A' && prod(c.new):
			remove = append(remove, c.new)
		case c.status == 'R' && (prod(c.old) || prod(c.new)):
			if prod(c.new) {
				remove = append(remove, c.new)
			}
			if prod(c.old) {
				restore = append(restore, c.old)
			}
		case (c.status == 'M' || c.status == 'D') && prod(c.old):
			restore = append(restore, c.old)
		}
	}
	res.reverted, res.removed = restore, remove
	tests, other, err := selected(ctx, repo, res.parent, res.commit, cs)
	if err != nil {
		return res, err
	}
	res.tests = append(res.tests, other...)
	if len(restore)+len(remove) == 0 || len(tests) == 0 {
		return res, nil // nothing more to show; the report says why
	}

	tmp, err := os.MkdirTemp("", "fixcheck")
	if err != nil {
		return res, err
	}
	defer os.RemoveAll(tmp)
	wt := tmp + "/tree"
	if _, err := git(ctx, repo, "worktree", "add", "--detach", "--quiet", wt, res.commit); err != nil {
		return res, err
	}
	defer func() {
		// Not the caller's context: an interrupt must still clean up.
		_, _ = git(context.Background(), repo, "worktree", "remove", "--force", wt)
		_, _ = git(context.Background(), repo, "worktree", "prune")
	}()
	dirs := make([]string, 0, len(tests))
	for d := range tests {
		dirs = append(dirs, d)
	}
	slices.Sort(dirs)
	// First with the fix in place: a test that fails there is broken, and
	// what it does without the fix says nothing.
	brokenNames := map[string]map[string]string{} // dir -> test -> note
	for _, d := range dirs {
		rs, err := runPackage(ctx, wt, d, tests[d], opt)
		if err != nil {
			return res, err
		}
		for _, r := range rs {
			if r.verdict == fails || r.verdict == noBuild || r.verdict == notRun {
				if brokenNames[d] == nil {
					brokenNames[d] = map[string]string{}
				}
				note := r.note
				if r.verdict == noBuild {
					note = "the package does not build"
				}
				brokenNames[d][r.name] = note
			}
		}
	}

	if len(restore) > 0 {
		if _, err := git(ctx, wt, append([]string{"checkout", res.parent, "--"}, restore...)...); err != nil {
			return res, err
		}
	}
	if len(remove) > 0 {
		if _, err := git(ctx, wt, append([]string{"rm", "-q", "-f", "--"}, remove...)...); err != nil {
			return res, err
		}
	}
	for _, d := range dirs {
		var names []string
		for _, n := range tests[d] {
			if note, isBroken := brokenNames[d][n]; isBroken {
				res.tests = append(res.tests, testResult{pkg: d, name: n, verdict: broken, note: note})
			} else {
				names = append(names, n)
			}
		}
		if len(names) == 0 {
			continue
		}
		rs, err := runPackage(ctx, wt, d, names, opt)
		if err != nil {
			return res, err
		}
		res.tests = append(res.tests, rs...)
	}
	return res, nil
}

// testEvent is a line of go test -json.
type testEvent struct {
	Action      string
	Package     string
	Test        string
	Output      string
	FailedBuild string
}

// runPackage runs the named tests of the package in dir (relative to the
// worktree) and says what each did.
func runPackage(ctx context.Context, wt, dir string, names []string, opt options) ([]testResult, error) {
	args := []string{"test", "-json", "-count=1"}
	if opt.race {
		args = append(args, "-race")
	}
	modDir, rel := moduleOf(wt, dir)
	args = append(args, "-run", "^("+strings.Join(names, "|")+")$", rel)
	return goTest(ctx, modDir, args, dir, names)
}

// moduleOf finds the module that holds the package directory dir of the
// worktree wt: the nearest go.mod at or above wt/dir, inside wt. It returns
// that module's directory and the package's pattern relative to it. A tree
// from before a split into modules has one go.mod at its root, and one from
// after it has several, so no registry is needed.
func moduleOf(wt, dir string) (modDir, pattern string) {
	d := filepath.FromSlash(dir)
	for {
		if _, err := os.Stat(filepath.Join(wt, d, "go.mod")); err == nil || d == "." || d == "" {
			break
		}
		d = filepath.Dir(d)
	}
	if d == "" {
		d = "."
	}
	rel, err := filepath.Rel(d, filepath.FromSlash(dir))
	if err != nil || rel == "." {
		return filepath.Join(wt, d), "."
	}
	return filepath.Join(wt, d), "./" + filepath.ToSlash(rel)
}

func goTest(ctx context.Context, modDir string, args []string, pkg string, names []string) ([]testResult, error) {
	cmd := exec.CommandContext(ctx, "go", args...)
	cmd.Dir = modDir
	cmd.Env = append(os.Environ(), "GOWORK=off")
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	err := cmd.Run()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		return nil, err
	}
	status := map[string]string{} // top-level test -> pass, fail, skip
	buildFailed := false
	pkgFailed := false
	var tail []string
	dec := json.NewDecoder(&out)
	for dec.More() {
		var ev testEvent
		if err := dec.Decode(&ev); err != nil {
			return nil, fmt.Errorf("go test -json output: %w", err)
		}
		if ev.FailedBuild != "" || strings.Contains(ev.Output, "[build failed]") || strings.Contains(ev.Output, "[setup failed]") {
			buildFailed = true
		}
		if ev.Test == "" {
			if ev.Action == "fail" && ev.Package != "" {
				pkgFailed = true
			}
			if ev.Output != "" {
				tail = append(tail, strings.TrimRight(ev.Output, "\n"))
			}
			continue
		}
		top, _, _ := strings.Cut(ev.Test, "/")
		switch ev.Action {
		case "fail":
			status[top] = "fail"
		case "pass", "skip":
			if status[top] != "fail" && (ev.Test == top || status[top] == "") {
				status[top] = ev.Action
			}
		}
	}
	// A package that failed although none of the named tests did (a leak
	// that TestMain found, an os.Exit) fails the run, and the tests that
	// passed alone did not pass it.
	pkgOnly := pkgFailed && !buildFailed
	for _, n := range names {
		if status[n] == "fail" {
			pkgOnly = false
		}
	}
	var out2 []testResult
	for _, n := range names {
		r := testResult{pkg: pkg, name: n}
		switch status[n] {
		case "fail":
			r.verdict = fails
		case "pass":
			if pkgOnly {
				r.verdict, r.note = fails, "the package failed, not this test (a leak found in TestMain?): "+firstLines(tail, errb.String())
			} else {
				r.verdict = passes
			}
		case "skip":
			r.verdict = skipped
		default:
			if buildFailed {
				r.verdict = noBuild
			} else {
				r.verdict, r.note = notRun, firstLines(tail, errb.String())
			}
		}
		out2 = append(out2, r)
	}
	return out2, nil
}

func firstLines(tail []string, stderr string) string {
	s := strings.TrimSpace(strings.Join(tail, " | ") + " " + stderr)
	if len(s) > 200 {
		s = s[:200] + "..."
	}
	return s
}
