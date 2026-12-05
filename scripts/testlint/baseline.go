package main

import (
	"bufio"
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
)

// baselineFile is where the baseline lives, relative to the repository root.
const baselineFile = "scripts/testlint/baseline.txt"

// baselinedRules are the rules that start from a baseline: a finding of one
// of them is allowed only if the baseline lists its site. The other rules
// (the time waits, the file system primitives) have none and never will: a
// site is fixed, or annotated with a reason.
var baselinedRules = map[string]bool{
	"testgo":   true,
	"deadline": true,
	"embed":    true,
}

// finding is one use of something a rule refuses.
type finding struct {
	rule string
	pos  string // file:line, as the file was walked
	file string // slash path relative to the root
	fn   string // the enclosing function, or the type for a type rule; "-" at file level
	msg  string
}

func (f finding) site() site { return site{f.rule, f.file, f.fn} }

// site is what a baseline line counts findings of. It is the function, not
// the line, so that an edit above does not stale the baseline, while a new
// offence in another function still stands out.
type site struct{ rule, file, fn string }

func (s site) String() string { return s.rule + " " + s.file + " " + s.fn }

// reporter collects the findings of one file.
type reporter struct {
	fset    *token.FileSet
	rel     string
	allowed map[int]bool // lines that carry the file's annotation, with a reason
	funcs   []*ast.FuncDecl
	found   []finding
}

func newReporter(fset *token.FileSet, f *ast.File, rel string, allowed map[int]bool) *reporter {
	r := &reporter{fset: fset, rel: rel, allowed: allowed}
	for _, d := range f.Decls {
		if fd, ok := d.(*ast.FuncDecl); ok {
			r.funcs = append(r.funcs, fd)
		}
	}
	return r
}

// flag records a finding of rule at pos unless its line is annotated.
func (r *reporter) flag(rule string, pos token.Pos, what string) {
	r.flagIn(r.allowed, rule, r.enclosing(pos), pos, what)
}

// flagIn is flag with the annotated lines and the site's function given.
func (r *reporter) flagIn(allowed map[int]bool, rule, fn string, pos token.Pos, what string) {
	p := r.fset.Position(pos)
	if allowed[p.Line] {
		return
	}
	r.found = append(r.found, finding{rule: rule, pos: fmt.Sprintf("%s:%d", p.Filename, p.Line), file: r.rel, fn: fn, msg: what})
}

// enclosing is the declaration that holds pos, as "(*T).Name", "Name", or "-".
func (r *reporter) enclosing(pos token.Pos) string {
	for _, fd := range r.funcs {
		if fd.Pos() <= pos && pos <= fd.End() {
			return funcName(fd)
		}
	}
	return "-"
}

func funcName(fd *ast.FuncDecl) string {
	if fd.Recv == nil || len(fd.Recv.List) == 0 {
		return fd.Name.Name
	}
	recv := types.ExprString(fd.Recv.List[0].Type)
	if strings.HasPrefix(recv, "*") {
		return "(" + recv + ")." + fd.Name.Name
	}
	return "(" + recv + ")." + fd.Name.Name
}

// readBaseline reads a baseline file. A missing file is an empty baseline.
// Lines are "<rule> <file> <function> <count>"; # starts a comment.
func readBaseline(path string) (map[site]int, error) {
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return parseBaseline(f.Name(), bufio.NewScanner(f), false)
}

// parseBaseline reads baseline lines. With retired set (an older revision's
// file) the lines of a rule that has since left baselinedRules are skipped:
// a rule that left can only have shrunk, so there is nothing to compare.
func parseBaseline(name string, sc *bufio.Scanner, retired bool) (map[site]int, error) {
	out := map[site]int{}
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 4 {
			return nil, fmt.Errorf("%s:%d: want <rule> <file> <function> <count>", name, n)
		}
		count, err := strconv.Atoi(fields[len(fields)-1])
		if err != nil || count < 1 {
			return nil, fmt.Errorf("%s:%d: the count must be a positive number", name, n)
		}
		s := site{fields[0], fields[1], strings.Join(fields[2:len(fields)-1], " ")}
		if !baselinedRules[s.rule] {
			if retired {
				continue
			}
			return nil, fmt.Errorf("%s:%d: %q is not a rule with a baseline", name, n, s.rule)
		}
		if _, dup := out[s]; dup {
			return nil, fmt.Errorf("%s:%d: %s listed twice", name, n, s)
		}
		out[s] = count
	}
	return out, sc.Err()
}

// applyBaseline returns the problems to report: every finding of a rule
// without a baseline, every finding at a site that has more of them than the
// baseline allows (all of the site's, so that the new one can be told from
// the old by its line), and every baseline line that now allows more than
// there are (stale: lower the count or delete the line). baselineName is
// what stale lines are reported against.
func applyBaseline(found []finding, base map[site]int, baselineName string) []string {
	var out []string
	count := map[site]int{}
	for _, f := range found {
		if baselinedRules[f.rule] {
			count[f.site()]++
		}
	}
	for _, f := range found {
		if !baselinedRules[f.rule] {
			out = append(out, f.pos+": "+f.msg)
			continue
		}
		s := f.site()
		switch allowed := base[s]; {
		case count[s] <= allowed:
		case allowed == 0:
			out = append(out, fmt.Sprintf("%s: %s (new: %s is not in the baseline)", f.pos, f.msg, s))
		default:
			out = append(out, fmt.Sprintf("%s: %s (%d at %s, the baseline allows %d)", f.pos, f.msg, count[s], s, allowed))
		}
	}
	var stale []string
	for s, allowed := range base {
		if count[s] < allowed {
			stale = append(stale, fmt.Sprintf("%s: stale: %s has %d, the baseline says %d: lower the count or delete the line", baselineName, s, count[s], allowed))
		}
	}
	slices.Sort(stale)
	return append(out, stale...)
}

// formatBaseline is the baselined findings in the baseline's format, sorted.
func formatBaseline(found []finding) string {
	count := map[site]int{}
	for _, f := range found {
		if baselinedRules[f.rule] {
			count[f.site()]++
		}
	}
	var lines []string
	for s, n := range count {
		lines = append(lines, fmt.Sprintf("%s %d\n", s, n))
	}
	slices.Sort(lines)
	return strings.Join(lines, "")
}

// trailerKey is the commit trailer that waives the growth check for the
// sites it names: `lint-baseline: <rule> <file>:<function> [<file>:<function>...]`,
// with an optional ` -- <reason>` after the sites. It is for a renamed or
// moved function, whose site is a new line, and for an exception that was
// argued for in review. It waives exactly the named rule and sites and
// nothing else, and it never waives that a rule's sites are all listed.
const trailerKey = "lint-baseline"

// baselineGrew compares the baseline in the working tree with the one at git
// revision rev, per rule, file and function, and returns a problem for each
// site that is new or has a higher count. A swap (one function's count down,
// another's up) is growth, as is a rule that had no line and now has one in
// a function the baseline never listed.
//
// A rule with no line at rev is a new rule, whose first baseline arrives
// with it: its sites are not compared with anything, but every site of it
// that the code has must be in the baseline file. (Once a rule's baseline is
// empty its code stops accepting lines, by leaving baselinedRules, so that a
// cleaned rule cannot be refilled this way.)
//
// A commit between rev and HEAD with a lint-baseline trailer waives the
// growth of the rule and sites it names, no other growth, and not the
// completeness of a new rule. In CI the checkout needs the
// history back to rev (fetch-depth 0, or at least what rev..HEAD spans plus
// rev itself). A revision without a baseline has nothing to compare with.
func baselineGrew(root, rev string) ([]string, error) {
	now, err := readBaseline(root + "/" + baselineFile)
	if err != nil {
		return nil, err
	}
	cmd := exec.Command("git", "-C", root, "show", rev+":"+baselineFile)
	raw, err := cmd.Output()
	if err != nil {
		// Either the revision is unknown, which is an error, or it has no
		// baseline yet, which is not: tell the two apart.
		if exec.Command("git", "-C", root, "rev-parse", "--verify", "--quiet", rev+"^{commit}").Run() != nil {
			return nil, fmt.Errorf("git cannot find revision %q (a CI checkout needs the full history of the base branch)", rev)
		}
		return nil, nil
	}
	before, err := parseBaseline(rev+":"+baselineFile, bufio.NewScanner(strings.NewReader(string(raw))), true)
	if err != nil {
		return nil, err
	}
	knownRule := map[string]bool{}
	for s := range before {
		knownRule[s.rule] = true
	}
	type growth struct {
		site site
		msg  string
	}
	var grew []growth
	var out []string
	for s, n := range now {
		switch was := before[s]; {
		case !knownRule[s.rule] || n <= was:
		case was == 0:
			grew = append(grew, growth{s, fmt.Sprintf("%s: %s is new in the baseline (it was not there at %s)", baselineFile, s, rev)})
		default:
			grew = append(grew, growth{s, fmt.Sprintf("%s: %s has %d, it had %d at %s", baselineFile, s, n, was, rev)})
		}
	}
	slices.SortFunc(grew, func(a, b growth) int { return strings.Compare(a.msg, b.msg) })

	found, err := scan(root)
	if err != nil {
		return nil, err
	}
	count := map[site]int{}
	for _, f := range found {
		if baselinedRules[f.rule] && !knownRule[f.rule] {
			count[f.site()]++
		}
	}
	for s, n := range count {
		if now[s] < n {
			out = append(out, fmt.Sprintf("%s: rule %s is new, so every one of its sites must be listed, and %s has %d, the baseline lists %d", baselineFile, s.rule, s, n, now[s]))
		}
	}
	slices.Sort(out)

	waived, bad, err := waivedByTrailer(root, rev)
	if err != nil {
		return nil, err
	}
	out = append(out, bad...)
	var unwaived []string
	for _, g := range grew {
		if !waived[g.site] {
			unwaived = append(unwaived, g.msg)
		}
	}
	return append(unwaived, out...), nil
}

// waivedByTrailer returns the sites that a lint-baseline trailer on a commit
// in rev..HEAD names (CI runs this on pull requests and on pushes to other
// branches, never on a push to main: a squash merge drops the trailers of
// the commits it squashed, and the pull request already passed the check), and a problem for each trailer that is not of the form
// `<rule> <file>:<function> [...]` with a rule that has a baseline.
func waivedByTrailer(root, rev string) (map[site]bool, []string, error) {
	out, err := exec.Command("git", "-C", root, "log", "--format=%(trailers:key="+trailerKey+",valueonly,unfold)", rev+"..HEAD").Output()
	if err != nil {
		return nil, nil, fmt.Errorf("reading commit trailers since %s: %w", rev, err)
	}
	waived := map[site]bool{}
	var bad []string
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		sites, _, _ := strings.Cut(line, " -- ")
		fields := strings.Fields(sites)
		ok := len(fields) >= 2 && baselinedRules[fields[0]]
		var these []site
		for _, f := range fields[min(1, len(fields)):] {
			file, fn, found := strings.Cut(f, ":")
			if !found || file == "" || fn == "" {
				ok = false
				break
			}
			these = append(these, site{fields[0], file, fn})
		}
		if !ok {
			bad = append(bad, fmt.Sprintf("commit trailer %s: %q: want `<rule> <file>:<function> [<file>:<function>...]` with a rule that has a baseline", trailerKey, line))
			continue
		}
		for _, s := range these {
			waived[s] = true
		}
	}
	return waived, bad, nil
}
