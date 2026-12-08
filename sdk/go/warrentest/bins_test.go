package warrentest

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type fake struct {
	skipped, fatal string
}

func (f *fake) Helper()                   {}
func (f *fake) Logf(string, ...any)       {}
func (f *fake) Cleanup(func())            {}
func (f *fake) Failed() bool              { return f.fatal != "" }
func (f *fake) Skipf(s string, a ...any)  { f.skipped = fmt.Sprintf(s, a...) }
func (f *fake) Fatalf(s string, a ...any) { f.fatal = fmt.Sprintf(s, a...) }

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestUnsetSkipsWithTheCommand(t *testing.T) {
	var f fake
	bins(&f, env(nil))
	if !strings.Contains(f.skipped, "go run ./scripts/devbins -o") || !strings.Contains(f.skipped, BinEnv) || f.fatal != "" {
		t.Fatalf("skipped=%q fatal=%q", f.skipped, f.fatal)
	}
}

func TestUnsetFailsWhenRequired(t *testing.T) {
	var f fake
	bins(&f, env(map[string]string{RequireEnv: "1"}))
	if f.fatal == "" || f.skipped != "" {
		t.Fatalf("skipped=%q fatal=%q", f.skipped, f.fatal)
	}
}

func TestSetChecksWarren(t *testing.T) {
	dir := t.TempDir()
	var f fake
	bins(&f, env(map[string]string{BinEnv: dir}))
	if f.fatal == "" {
		t.Fatal("a directory without warren was accepted")
	}
	script := "#!/bin/sh\n[ \"$1\" = version ] && echo warren-test\n"
	if err := os.WriteFile(filepath.Join(dir, "warren"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	f = fake{}
	if got := bins(&f, env(map[string]string{BinEnv: dir})); got != dir || f.fatal != "" || f.skipped != "" {
		t.Fatalf("got %q skipped=%q fatal=%q", got, f.skipped, f.fatal)
	}
	if err := os.WriteFile(filepath.Join(dir, "warren"), []byte("#!/bin/sh\nexit 3\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	f = fake{}
	bins(&f, env(map[string]string{BinEnv: dir}))
	if f.fatal == "" {
		t.Fatal("a warren that fails version was accepted")
	}
}
