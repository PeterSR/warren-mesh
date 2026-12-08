package meshtest

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// fake records what Bins did with its test. Like the real one, Skipf and
// Fatalf are followed by a return in Bins.
type fake struct {
	t              *testing.T
	skipped, fatal string
	logged         []string
}

func (f *fake) Helper()                  {}
func (f *fake) TempDir() string          { return f.t.TempDir() }
func (f *fake) Logf(s string, a ...any)  { f.logged = append(f.logged, fmt.Sprintf(s, a...)) }
func (f *fake) Skipf(s string, a ...any) { f.skipped = fmt.Sprintf(s, a...) }
func (f *fake) Fatalf(s string, a ...any) {
	if f.fatal == "" {
		f.fatal = fmt.Sprintf(s, a...)
	}
}

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestUnsetSkipsWithTheCommand(t *testing.T) {
	f := &fake{t: t}
	bins(f, env(nil))
	for _, want := range []string{"go run ./scripts/devbins -o /absolute/path/to/bin", BinEnv, RequireEnv + "=1"} {
		if !strings.Contains(f.skipped, want) {
			t.Errorf("skip message lacks %q: %q", want, f.skipped)
		}
	}
	if f.fatal != "" {
		t.Fatalf("fatal %q", f.fatal)
	}
}

func TestRequireIsExactlyOne(t *testing.T) {
	for v, requires := range map[string]bool{"1": true, "0": false, "": false, "true": false, "yes": false, "2": false} {
		f := &fake{t: t}
		bins(f, env(map[string]string{RequireEnv: v}))
		if requires && (f.fatal == "" || f.skipped != "") {
			t.Errorf("%s=%q: skipped=%q fatal=%q, want a failure", RequireEnv, v, f.skipped, f.fatal)
		}
		if !requires && (f.fatal != "" || f.skipped == "") {
			t.Errorf("%s=%q: skipped=%q fatal=%q, want a skip", RequireEnv, v, f.skipped, f.fatal)
		}
	}
	f := &fake{t: t}
	bins(f, env(map[string]string{RequireEnv: "1"}))
	if !strings.Contains(f.fatal, "devbins") || !strings.Contains(f.fatal, RequireEnv+"=1 is set") {
		t.Errorf("failure message %q", f.fatal)
	}
}

// writeSet writes a devbins-shaped directory whose warren answers version.
func writeSet(t *testing.T, dir string, names ...string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, n := range names {
		if err := os.WriteFile(filepath.Join(dir, n), []byte("#!/bin/sh\n[ \"$1\" = version ] && echo warren-test\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	raw, _ := json.Marshal(stamp{Version: "v-test", Go: "go-test", Commit: "c0ffee", Binaries: names})
	if err := os.WriteFile(filepath.Join(dir, StampFile), raw, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestSetDirectoryIsChecked(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the fake warren is a shell script")
	}
	t.Run("complete", func(t *testing.T) {
		dir := t.TempDir()
		writeSet(t, dir, "warren", "warren-exec")
		f := &fake{t: t}
		if got := bins(f, env(map[string]string{BinEnv: dir})); got != dir || f.fatal != "" || f.skipped != "" {
			t.Fatalf("got %q skipped=%q fatal=%q", got, f.skipped, f.fatal)
		}
		if len(f.logged) != 1 || !strings.Contains(f.logged[0], "v-test") || !strings.Contains(f.logged[0], "c0ffee") {
			t.Fatalf("logged %q, want the version", f.logged)
		}
	})
	t.Run("relative", func(t *testing.T) {
		dir := t.TempDir()
		writeSet(t, filepath.Join(dir, "set"), "warren")
		t.Chdir(dir)
		f := &fake{t: t}
		got := bins(f, env(map[string]string{BinEnv: "set"}))
		if f.fatal != "" || !filepath.IsAbs(got) || filepath.Base(got) != "set" {
			t.Fatalf("got %q fatal=%q", got, f.fatal)
		}
	})
	t.Run("no stamp", func(t *testing.T) {
		dir := t.TempDir()
		writeSet(t, dir, "warren")
		os.Remove(filepath.Join(dir, StampFile))
		f := &fake{t: t}
		bins(f, env(map[string]string{BinEnv: dir}))
		if !strings.Contains(f.fatal, BinEnv) {
			t.Fatalf("fatal %q", f.fatal)
		}
	})
	t.Run("a listed binary is missing", func(t *testing.T) {
		dir := t.TempDir()
		writeSet(t, dir, "warren", "warren-exec")
		os.Remove(filepath.Join(dir, "warren-exec"))
		f := &fake{t: t}
		bins(f, env(map[string]string{BinEnv: dir}))
		if !strings.Contains(f.fatal, BinEnv) || !strings.Contains(f.fatal, "warren-exec") {
			t.Fatalf("fatal %q", f.fatal)
		}
	})
	t.Run("warren fails version", func(t *testing.T) {
		dir := t.TempDir()
		writeSet(t, dir, "warren")
		os.WriteFile(filepath.Join(dir, "warren"), []byte("#!/bin/sh\nexit 3\n"), 0o755)
		f := &fake{t: t}
		bins(f, env(map[string]string{BinEnv: dir}))
		if f.fatal == "" {
			t.Fatal("a warren that fails version was accepted")
		}
	})
	t.Run("no warren listed", func(t *testing.T) {
		dir := t.TempDir()
		writeSet(t, dir, "warren-exec")
		f := &fake{t: t}
		bins(f, env(map[string]string{BinEnv: dir}))
		if f.fatal == "" {
			t.Fatal("a set without warren was accepted")
		}
	})
}
