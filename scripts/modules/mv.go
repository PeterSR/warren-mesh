package main

import (
	"bytes"
	"fmt"
	"go/parser"
	"go/scanner"
	"go/token"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/modules"
)

var textExt = []string{".go", ".yml", ".yaml", ".md", ".txt", ".sh"}

func git(dir string, args ...string) ([]byte, error) {
	c := exec.Command("git", args...)
	c.Dir = dir
	var eb bytes.Buffer
	c.Stderr = &eb
	out, err := c.Output()
	if err != nil {
		return nil, fmt.Errorf("git %v: %v: %s", args, err, eb.String())
	}
	return out, nil
}

func isPathChar(b byte) bool {
	return b == '_' || b == '-' || b >= '0' && b <= '9' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z'
}

func postOK(s string, k int) bool {
	return k == len(s) || strings.IndexByte("/. \t\r\n\"'`)],:#", s[k]) >= 0
}

func preOK(s string, j int) bool {
	if j == 0 || strings.IndexByte(" \t\r\n\"'`([,=:", s[j-1]) >= 0 {
		return true
	}
	return j >= 2 && (s[j-2:j] == "./" || s[j-2:j] == "\"/")
}

type span struct {
	a, b int
	repl string
}

type seg struct {
	a, b    int
	comment bool
	imp     bool
}

func goSegments(src []byte) []seg {
	fset := token.NewFileSet()
	f := fset.AddFile("x.go", -1, len(src))
	imports := map[int]bool{}
	if af, err := parser.ParseFile(token.NewFileSet(), "", src, parser.ImportsOnly); err == nil {
		for _, is := range af.Imports {
			imports[int(is.Path.Pos())-1] = true
		}
	}
	var s scanner.Scanner
	s.Init(f, src, nil, scanner.ScanComments)
	var out []seg
	for {
		pos, tok, lit := s.Scan()
		if tok == token.EOF {
			return out
		}
		if tok == token.STRING || tok == token.COMMENT {
			off := f.Offset(pos)
			out = append(out, seg{off, off + len(lit), tok == token.COMMENT, imports[off]})
		}
	}
}

func mv(root, old, new string, report io.Writer) error {
	// rule 1
	if strings.HasPrefix(new, old+"/") {
		tmp := path.Join(path.Dir(old), "."+path.Base(old)+".mvtmp")
		if _, err := git(root, "mv", old, tmp); err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Join(root, filepath.Dir(new)), 0o755); err != nil {
			return err
		}
		if _, err := git(root, "mv", tmp, new); err != nil {
			return err
		}
	} else {
		if err := os.MkdirAll(filepath.Join(root, filepath.Dir(new)), 0o755); err != nil {
			return err
		}
		if _, err := git(root, "mv", old, new); err != nil {
			return err
		}
		for d := path.Dir(old); d != "." && d != "/"; d = path.Dir(d) {
			if err := os.Remove(filepath.Join(root, d)); err != nil {
				break // not empty
			}
		}
	}
	rest := ""
	if strings.HasPrefix(new, old+"/") {
		rest = new[len(old):]
	}
	single := !strings.Contains(old, "/")
	out, err := git(root, "ls-files", "-z")
	if err != nil {
		return err
	}
	var touched []string
	files := strings.Split(strings.TrimRight(string(out), "\x00"), "\x00")
	for _, f := range files {
		if f == "" || f == "CHANGELOG.md" || f == "scripts/modules/moves.txt" || strings.HasPrefix(f, "scripts/modules/testdata/") {
			continue
		}
		text := path.Base(f) == "Containerfile"
		for _, e := range textExt {
			text = text || strings.HasSuffix(f, e)
		}
		if !text {
			continue
		}
		full := filepath.Join(root, f)
		if fi, err := os.Lstat(full); err != nil || !fi.Mode().IsRegular() {
			continue
		}
		srcB, err := os.ReadFile(full)
		if err != nil {
			return err
		}
		src := string(srcB)
		var spans []span
		// rule 2
		pat := modules.Root + "/" + old
		for i := 0; ; {
			j := strings.Index(src[i:], pat)
			if j < 0 {
				break
			}
			j += i
			k := j + len(pat)
			i = j + 1
			if k < len(src) && isPathChar(src[k]) {
				continue
			}
			if rest != "" && strings.HasPrefix(src[k:], rest) {
				m := k + len(rest)
				if m == len(src) || !isPathChar(src[m]) {
					continue // rule 4
				}
			}
			spans = append(spans, span{j, k, modules.Root + "/" + new})
		}
		isGo := strings.HasSuffix(f, ".go")
		var segs []seg
		if isGo {
			segs = goSegments(srcB)
		}
		segOf := func(j int) *seg {
			x := sort.Search(len(segs), func(i int) bool { return segs[i].a > j }) - 1
			if x >= 0 && segs[x].a <= j && j < segs[x].b {
				return &segs[x]
			}
			return nil
		}
		// rule 3
		for i := 0; ; {
			j := strings.Index(src[i:], old)
			if j < 0 {
				break
			}
			j += i
			k := j + len(old)
			i = j + 1
			if !preOK(src, j) || !postOK(src, k) {
				continue
			}
			if rest != "" && strings.HasPrefix(src[k:], rest) && postOK(src, k+len(rest)) {
				continue // rule 4
			}
			if isGo {
				sg := segOf(j)
				if sg == nil || k > sg.b {
					continue
				}
				if single && sg.comment && j >= 8 && src[j-8:j] == "Package " {
					continue // rule 5
				}
			}
			spans = append(spans, span{j, k, new})
		}
		if len(spans) == 0 {
			continue
		}
		sort.Slice(spans, func(a, b int) bool { return spans[a].a < spans[b].a })
		var merged []span
		for _, sp := range spans {
			if len(merged) > 0 && sp.a < merged[len(merged)-1].b {
				continue
			}
			merged = append(merged, sp)
		}
		var sb strings.Builder
		last := 0
		for _, sp := range merged {
			sb.WriteString(src[last:sp.a])
			sb.WriteString(sp.repl)
			last = sp.b
		}
		sb.WriteString(src[last:])
		dst := sb.String()
		if dst == src {
			continue
		}
		// rule 8: report string-literal rewrites that are not import paths
		if isGo {
			done := map[int]bool{}
			for _, sp := range merged {
				sg := segOf(sp.a)
				if sg == nil || sg.comment || sg.imp || done[sg.a] {
					continue
				}
				done[sg.a] = true
				before := src[sg.a:sg.b]
				var ab strings.Builder
				pos := sg.a
				for _, sp2 := range merged {
					if sp2.a >= sg.a && sp2.b <= sg.b {
						ab.WriteString(src[pos:sp2.a])
						ab.WriteString(sp2.repl)
						pos = sp2.b
					}
				}
				ab.WriteString(src[pos:sg.b])
				after := ab.String()
				line := strings.Count(src[:sg.a], "\n") + 1
				fmt.Fprintf(report, "%s:%d: %s -> %s\n", f, line, before, after)
			}
		}
		if err := os.WriteFile(full, []byte(dst), 0o644); err != nil {
			return err
		}
		if isGo {
			touched = append(touched, full)
		}
	}
	if len(touched) > 0 {
		c := exec.Command("gofmt", append([]string{"-w"}, touched...)...)
		if b, err := c.CombinedOutput(); err != nil {
			return fmt.Errorf("gofmt: %v: %s", err, b)
		}
	}
	mf := filepath.Join(root, "scripts", "modules", "moves.txt")
	if err := os.MkdirAll(filepath.Dir(mf), 0o755); err != nil {
		return err
	}
	fh, err := os.OpenFile(mf, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	fmt.Fprintf(fh, "%s %s\n", old, new)
	if err := fh.Close(); err != nil {
		return err
	}
	_, err = git(root, "add", "-A", "scripts/modules/moves.txt")
	return err
}
