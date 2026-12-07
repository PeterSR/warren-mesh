package main

import (
	"bufio"
	"bytes"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestMv runs every case of testdata/cases.txt: "<old> <new> <fixture>".
// The fixture's in/ tree becomes a temp git repository, mv runs on it, and
// the result must equal want/; report.txt, if present, is the string report.
func TestMv(t *testing.T) {
	f, err := os.Open(filepath.Join("testdata", "cases.txt"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	n := 0
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		w := strings.Fields(line)
		if len(w) != 3 {
			t.Fatalf("bad case line %q", line)
		}
		n++
		old, nw, fx := w[0], w[1], w[2]
		t.Run(fx, func(t *testing.T) {
			dir := t.TempDir()
			copyTree(t, filepath.Join("testdata", fx, "in"), dir)
			for _, a := range [][]string{{"init", "-q"}, {"add", "-A"}, {"-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "in"}} {
				c := exec.Command("git", a...)
				c.Dir = dir
				if b, err := c.CombinedOutput(); err != nil {
					t.Fatalf("git %v: %v %s", a, err, b)
				}
			}
			var rep bytes.Buffer
			if err := mv(dir, old, nw, &rep); err != nil {
				t.Fatal(err)
			}
			got := readTree(t, dir)
			want := readTree(t, filepath.Join("testdata", fx, "want"))
			delete(got, "scripts/modules/moves.txt")
			for k, v := range want {
				if got[k] != v {
					t.Errorf("%s:\ngot:\n%s\nwant:\n%s", k, got[k], v)
				}
			}
			for k := range got {
				if _, ok := want[k]; !ok {
					t.Errorf("unexpected file %s", k)
				}
			}
			if b, err := os.ReadFile(filepath.Join("testdata", fx, "report.txt")); err == nil && rep.String() != string(b) {
				t.Errorf("report:\n%s\nwant:\n%s", rep.String(), b)
			}
			if empty, err := os.ReadFile(filepath.Join("testdata", fx, "gone.txt")); err == nil {
				for _, d := range strings.Fields(string(empty)) {
					if _, err := os.Stat(filepath.Join(dir, d)); err == nil {
						t.Errorf("%s still on disk", d)
					}
				}
			}
		})
	}
	if n == 0 {
		t.Fatal("no cases")
	}
}

func copyTree(t *testing.T, from, to string) {
	t.Helper()
	err := filepath.WalkDir(from, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(from, p)
		if d.IsDir() {
			return os.MkdirAll(filepath.Join(to, rel), 0o755)
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(to, rel), b, 0o644)
	})
	if err != nil {
		t.Fatal(err)
	}
}

func readTree(t *testing.T, root string) map[string]string {
	t.Helper()
	out := map[string]string{}
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == ".git" {
				return filepath.SkipDir
			}
			return nil
		}
		rel, _ := filepath.Rel(root, p)
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		out[filepath.ToSlash(rel)] = string(b)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}
