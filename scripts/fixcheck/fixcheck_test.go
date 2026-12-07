package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

type repo struct {
	t    *testing.T
	root string
}

func (r repo) git(args ...string) string {
	r.t.Helper()
	cmd := exec.Command("git", append([]string{"-C", r.root, "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false", "-c", "tag.gpgsign=false"}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		r.t.Fatalf("git %v: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func (r repo) write(name, src string) {
	r.t.Helper()
	p := filepath.Join(r.root, name)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		r.t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(src), 0o644); err != nil {
		r.t.Fatal(err)
	}
}

func (r repo) commit(msg string) string {
	r.t.Helper()
	r.git("add", "-A")
	r.git("commit", "-q", "-m", msg)
	return r.git("rev-parse", "HEAD")
}

func newRepo(t *testing.T) repo {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("no git")
	}
	r := repo{t, t.TempDir()}
	r.git("init", "-q")
	r.write("go.mod", "module example.com/fx\n\ngo 1.24\n")
	return r
}

func verdicts(res result) map[string]verdict {
	out := map[string]verdict{}
	for _, tr := range res.tests {
		out[tr.pkg+"."+tr.name] = tr.verdict
	}
	return out
}

func TestFixcheck(t *testing.T) {
	r := newRepo(t)
	r.write("add/add.go", "package add\n\nfunc Add(a, b int) int { return a - b }\n")
	r.write("add/add_test.go", "package add\n\nimport \"testing\"\n\nfunc TestOld(t *testing.T) {\n\tif Add(0, 0) != 0 {\n\t\tt.Fatal(1)\n\t}\n}\n")
	r.write("dbl/doc.go", "package dbl\n")
	r.write("dbl/dbl_test.go", "package dbl\n")
	r.commit("the bug")

	r.write("add/add.go", "package add\n\nfunc Add(a, b int) int { return a + b }\n")
	r.write("add/add_test.go", "package add\n\nimport \"testing\"\n\nfunc TestOld(t *testing.T) {\n\tif Add(0, 0) != 0 {\n\t\tt.Fatal(1)\n\t}\n}\n\nfunc TestAdd(t *testing.T) {\n\tif Add(2, 3) != 5 {\n\t\tt.Fatal(\"2+3\")\n\t}\n\tt.Run(\"sub\", func(t *testing.T) {})\n}\n\nfunc TestAlways(t *testing.T) {}\n\nfunc TestSkips(t *testing.T) { t.Skip(\"x\") }\n\nfunc BenchmarkAdd(b *testing.B) {\n\tfor range b.N {\n\t\tif Add(2, 3) != 5 {\n\t\t\tb.Fatal(1)\n\t\t}\n\t}\n}\n")
	r.write("dbl/dbl.go", "package dbl\n\nfunc Double(x int) int { return 2 * x }\n")
	r.write("dbl/dbl_test.go", "package dbl\n\nimport \"testing\"\n\nfunc TestDouble(t *testing.T) {\n\tif Double(2) != 4 {\n\t\tt.Fatal(1)\n\t}\n}\n")
	fix := r.commit("the fix")

	res, err := check(context.Background(), r.root, fix, options{})
	if err != nil {
		t.Fatal(err)
	}
	got := verdicts(res)
	want := map[string]verdict{
		"add.TestAdd":    fails,
		"add.TestAlways": passes,
		"add.TestSkips":  skipped,
		"dbl.TestDouble": noBuild, // the file it needs was added by the commit
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s: %v, want %v", k, got[k], v)
		}
	}
	if _, ok := got["add.TestOld"]; ok {
		t.Errorf("TestOld was not touched by the commit but was run")
	}
	if _, ok := got["add.BenchmarkAdd"]; ok {
		t.Errorf("a benchmark was run")
	}
	if len(got) != len(want) {
		t.Errorf("ran %v, want %v", got, want)
	}
	if !res.bad() {
		t.Error("a commit with a test that passes without the fix was not reported")
	}
	if !strings.Contains(res.report(), "TestAlways PASSES without the fix") {
		t.Errorf("report:\n%s", res.report())
	}
	// The worktree is gone.
	if list := r.git("worktree", "list"); strings.Count(list, "\n") != 0 {
		t.Errorf("the temporary worktree was left behind:\n%s", list)
	}
	// And the real tree was not touched: the fix is still there.
	if b, _ := os.ReadFile(filepath.Join(r.root, "add/add.go")); !strings.Contains(string(b), "a + b") {
		t.Errorf("the checkout was changed:\n%s", b)
	}
}

func TestFixcheckAllNeedTheFix(t *testing.T) {
	r := newRepo(t)
	r.write("add/add.go", "package add\n\nfunc Add(a, b int) int { return a - b }\n")
	r.commit("the bug")
	r.write("add/add.go", "package add\n\nfunc Add(a, b int) int { return a + b }\n")
	r.write("add/add_test.go", "package add\n\nimport \"testing\"\n\nfunc TestAdd(t *testing.T) {\n\tif Add(2, 3) != 5 {\n\t\tt.Fatal(1)\n\t}\n}\n")
	res, err := check(context.Background(), r.root, r.commit("fix"), options{})
	if err != nil {
		t.Fatal(err)
	}
	if res.bad() || len(res.tests) != 1 {
		t.Fatalf("a test that fails without its fix was reported:\n%s", res.report())
	}
}

// A change to the body of one test selects that test only, and one that
// edits only a doc comment counts.
func TestFixcheckSelectsChangedFunctionsOnly(t *testing.T) {
	r := newRepo(t)
	r.write("p/p.go", "package p\n\nvar V = 1\n")
	r.write("p/p_test.go", "package p\n\nimport \"testing\"\n\nfunc TestA(t *testing.T) {\n\tt.Log(1)\n}\n\n// TestB is about b.\nfunc TestB(t *testing.T) {}\n\nfunc TestC(t *testing.T) {}\n\nfunc helper() {}\n")
	r.commit("base")
	r.write("p/p.go", "package p\n\nvar V = 2\n")
	r.write("p/p_test.go", "package p\n\nimport \"testing\"\n\nfunc TestA(t *testing.T) {\n\tt.Log(2)\n}\n\n// TestB is about b, and more.\nfunc TestB(t *testing.T) {}\n\nfunc TestC(t *testing.T) {}\n\nfunc helper() { _ = 1 }\n")
	c := r.commit("edit")
	sel, _, err := selected(context.Background(), r.root, c+"^", c, []change{{'M', "p/p.go", "p/p.go"}, {'M', "p/p_test.go", "p/p_test.go"}})
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(sel["p"], ","); got != "TestA,TestB" {
		t.Fatalf("selected %q, want TestA,TestB (not TestC, not the helper)", got)
	}
}

func TestFixcheckNothingToShow(t *testing.T) {
	r := newRepo(t)
	r.write("p/p.go", "package p\n")
	r.commit("base")
	r.write("p/p_test.go", "package p\n\nimport \"testing\"\n\nfunc TestA(t *testing.T) {}\n")
	res, err := check(context.Background(), r.root, r.commit("only a test"), options{})
	if err != nil {
		t.Fatal(err)
	}
	if !res.bad() || !strings.Contains(res.report(), "no fix to take away") {
		t.Fatalf("a commit with no production change was accepted:\n%s", res.report())
	}
	r.write("p/p.go", "package p\n\nvar X = 1\n")
	res, err = check(context.Background(), r.root, r.commit("only production"), options{})
	if err != nil {
		t.Fatal(err)
	}
	if !res.bad() || !strings.Contains(res.report(), "adds or changes no Test") {
		t.Fatalf("a commit with no test was accepted:\n%s", res.report())
	}
}

func TestFixcheckRename(t *testing.T) {
	r := newRepo(t)
	body := "package p\n\n// Name returns the name, as it was spelled before.\nfunc Name() string { return \"old\" }\n\nfunc other() {}\nfunc other2() {}\nfunc other3() {}\n"
	r.write("p/old.go", body)
	r.commit("base")
	r.git("mv", "p/old.go", "p/new.go")
	r.write("p/new.go", strings.Replace(body, "\"old\"", "\"new\"", 1))
	r.write("p/p_test.go", "package p\n\nimport \"testing\"\n\nfunc TestName(t *testing.T) {\n\tif Name() != \"new\" {\n\t\tt.Fatal(1)\n\t}\n}\n")
	res, err := check(context.Background(), r.root, r.commit("rename and fix"), options{})
	if err != nil {
		t.Fatal(err)
	}
	if res.bad() || len(res.removed) != 1 || len(res.reverted) != 1 {
		t.Fatalf("a renamed file was not put back as it was:\n%s", res.report())
	}
}

func TestFixcheckVerdicts(t *testing.T) {
	r := newRepo(t)
	r.write("p/p.go", "package p\n\nfunc A() int { return 1 }\n")
	r.write("q/q.go", "package q\n")
	r.commit("base")
	// TestUsesNew needs a name that only the fix adds; TestSkips is skipped.
	r.write("p/p.go", "package p\n\nfunc A() int { return 2 }\n\nfunc New() int { return 3 }\n")
	r.write("p/p_test.go", "package p\n\nimport \"testing\"\n\nfunc TestUsesNew(t *testing.T) { _ = New() }\n")
	r.write("q/q.go", "package q\n\nvar V = 1\n")
	r.write("q/q_test.go", "package q\n\nimport \"testing\"\n\nfunc TestSkips(t *testing.T) { t.Skip(\"not on this platform\") }\n")
	res, err := check(context.Background(), r.root, r.commit("fix"), options{})
	if err != nil {
		t.Fatal(err)
	}
	got := verdicts(res)
	if got["p.TestUsesNew"] != noBuild || got["q.TestSkips"] != skipped {
		t.Fatalf("verdicts %v:\n%s", got, res.report())
	}
	if res.bad() {
		t.Errorf("a skipped test beside one that needs the fix was bad:\n%s", res.report())
	}
	if !strings.Contains(res.report(), "DOES NOT BUILD without the fix") || !strings.Contains(res.report(), "SKIPPED") {
		t.Errorf("report:\n%s", res.report())
	}
	// Nothing but skips has shown nothing.
	only := result{reverted: []string{"p/p.go"}, tests: []testResult{{verdict: skipped}}}
	if !only.bad() {
		t.Error("a commit whose tests were all skipped was accepted")
	}
}

// A test that fails with the fix in place proves nothing about the fix: it
// would "fail without it" for any reason.
func TestFixcheckBrokenTestIsReported(t *testing.T) {
	r := newRepo(t)
	r.write("add/add.go", "package add\n\nfunc Add(a, b int) int { return a - b }\n")
	r.commit("the bug")
	r.write("add/add.go", "package add\n\nfunc Add(a, b int) int { return a + b }\n")
	r.write("add/add_test.go", "package add\n\nimport \"testing\"\n\nfunc TestAdd(t *testing.T) {\n\tif Add(2, 3) != 5 {\n\t\tt.Fatal(1)\n\t}\n}\n\nfunc TestWrong(t *testing.T) {\n\tif Add(2, 3) != 6 {\n\t\tt.Fatal(\"the test is wrong\")\n\t}\n}\n")
	res, err := check(context.Background(), r.root, r.commit("fix"), options{})
	if err != nil {
		t.Fatal(err)
	}
	got := verdicts(res)
	if got["add.TestWrong"] != broken || got["add.TestAdd"] != fails {
		t.Fatalf("verdicts %v:\n%s", got, res.report())
	}
	if !res.bad() || !strings.Contains(res.report(), "TestWrong IS BROKEN") {
		t.Errorf("a test that fails with the fix was not reported as broken:\n%s", res.report())
	}
}

// A package that layers.txt marks test-only is test code: changing it is
// part of the test, so it stays as the commit has it.
func TestFixcheckTestOnlyPackageStays(t *testing.T) {
	r := newRepo(t)
	r.write("scripts/layerlint/layers.txt", "# layers\nkit test-only\nkits/... test-only\nadd lib\n")
	r.write("add/add.go", "package add\n\nfunc Add(a, b int) int { return a - b }\n")
	r.write("kits/deep/kit.go", "package deep\n\nfunc Want() int { return 0 }\n")
	r.commit("the bug")
	r.write("add/add.go", "package add\n\nfunc Add(a, b int) int { return a + b }\n")
	r.write("kits/deep/kit.go", "package deep\n\nfunc Want() int { return 5 }\n")
	r.write("add/add_test.go", "package add\n\nimport (\n\t\"testing\"\n\n\t\"example.com/fx/kits/deep\"\n)\n\nfunc TestAdd(t *testing.T) {\n\tif Add(2, 3) != deep.Want() {\n\t\tt.Fatal(1)\n\t}\n}\n")
	res, err := check(context.Background(), r.root, r.commit("fix"), options{})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.reverted) != 1 || res.reverted[0] != "add/add.go" {
		t.Fatalf("restored %v, want only add/add.go (kits/deep is test code)", res.reverted)
	}
	if got := verdicts(res); got["add.TestAdd"] != fails || res.bad() {
		t.Fatalf("verdicts %v:\n%s", got, res.report())
	}
}

// A test in a file built for another platform cannot run here: it is
// skipped, not "did not run", which would make it look broken.
func TestFixcheckOtherPlatformTestsAreSkipped(t *testing.T) {
	r := newRepo(t)
	r.write("add/add.go", "package add\n\nfunc Add(a, b int) int { return a - b }\n")
	r.commit("the bug")
	other := "windows"
	if runtime.GOOS == "windows" {
		other = "linux"
	}
	r.write("add/add.go", "package add\n\nfunc Add(a, b int) int { return a + b }\n")
	r.write("add/add_test.go", "package add\n\nimport \"testing\"\n\nfunc TestAdd(t *testing.T) {\n\tif Add(2, 3) != 5 {\n\t\tt.Fatal(1)\n\t}\n}\n")
	r.write("add/other_"+other+"_test.go", "package add\n\nimport \"testing\"\n\nfunc TestByName(t *testing.T) {}\n")
	r.write("add/tagged_test.go", "//go:build "+other+"\n\npackage add\n\nimport \"testing\"\n\nfunc TestByTag(t *testing.T) {}\n")
	res, err := check(context.Background(), r.root, r.commit("fix"), options{})
	if err != nil {
		t.Fatal(err)
	}
	got := verdicts(res)
	if got["add.TestAdd"] != fails || got["add.TestByName"] != skipped || got["add.TestByTag"] != skipped {
		t.Fatalf("verdicts %v:\n%s", got, res.report())
	}
	if res.bad() {
		t.Errorf("tests for another platform made the commit bad:\n%s", res.report())
	}
}

// A package that fails although every named test passed (a leak that
// TestMain found) fails without the fix.
func TestFixcheckPackageFailureCounts(t *testing.T) {
	r := newRepo(t)
	r.write("p/p.go", "package p\n\nfunc Leak() bool { return true }\n")
	r.commit("the bug")
	r.write("p/p.go", "package p\n\nfunc Leak() bool { return false }\n")
	r.write("p/p_test.go", "package p\n\nimport (\n\t\"os\"\n\t\"testing\"\n)\n\nfunc TestMain(m *testing.M) {\n\tcode := m.Run()\n\tif Leak() {\n\t\tcode = 1\n\t}\n\tos.Exit(code)\n}\n\nfunc TestOK(t *testing.T) {}\n")
	res, err := check(context.Background(), r.root, r.commit("fix"), options{})
	if err != nil {
		t.Fatal(err)
	}
	if got := verdicts(res); got["p.TestOK"] != fails || res.bad() {
		t.Fatalf("verdicts %v:\n%s", got, res.report())
	}
}

// A package in a nested module is tested from that module's directory, so a
// tree split into several modules works as a single-module one does.
func TestFixcheckPackageInNestedModule(t *testing.T) {
	r := newRepo(t)
	r.write("nest/go.mod", "module example.com/fx/nest\n\ngo 1.24\n")
	r.write("nest/add/add.go", "package add\n\nfunc Add(a, b int) int { return a - b }\n")
	r.commit("the bug")
	r.write("nest/add/add.go", "package add\n\nfunc Add(a, b int) int { return a + b }\n")
	r.write("nest/add/add_test.go", "package add\n\nimport \"testing\"\n\nfunc TestAdd(t *testing.T) {\n\tif Add(2, 3) != 5 {\n\t\tt.Fatal(1)\n\t}\n}\n")
	res, err := check(context.Background(), r.root, r.commit("fix"), options{})
	if err != nil {
		t.Fatal(err)
	}
	got := verdicts(res)
	if got["nest/add.TestAdd"] != fails || res.bad() {
		t.Fatalf("verdicts %v:\n%s", got, res.report())
	}
}

func TestModuleOf(t *testing.T) {
	dir := t.TempDir()
	for _, f := range []string{"go.mod", "m/go.mod", "m/n/go.mod"} {
		p := filepath.Join(dir, filepath.FromSlash(f))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("module x\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for dir2, want := range map[string][2]string{
		"a/b":     {".", "./a/b"},
		"m":       {"m", "."},
		"m/x/y":   {"m", "./x/y"},
		"m/n/z":   {"m/n", "./z"},
		"m/n":     {"m/n", "."},
		"missing": {".", "./missing"},
	} {
		mod, pat := moduleOf(dir, dir2)
		if rel, _ := filepath.Rel(dir, mod); filepath.ToSlash(rel) != want[0] || pat != want[1] {
			t.Errorf("moduleOf(%q) = %q, %q; want %q", dir2, rel, pat, want)
		}
	}
}
