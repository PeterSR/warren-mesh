package main

import (
	"slices"
	"strings"
	"testing"
)

var testLayers = Layers{
	"internal/testwait":          Lib,
	"internal/fsutil":            Lib,
	"internal/proc":              Framework,
	"internal/grammar":           Vocabulary,
	"internal/store":             Engine,
	"internal/daemon":            Composition,
	"internal/e2e/...":           TestOnly,
	"internal/warrentest":        TestOnly,
	"internal/warrentest/memnet": TestOnly,
	"sdk/supervisor":             Engine,
	"sdk/selector":               Vocabulary,
	"cmd/...":                    Cmd,
	"cmd/warren-x/internal/fake": TestOnly,
}

func problems(t *testing.T, baseline []string, pkgs ...Package) string {
	t.Helper()
	b := map[string]bool{}
	for _, k := range baseline {
		b[k] = true
	}
	return strings.Join(Check(testLayers, b, pkgs), "\n")
}

func TestCheck(t *testing.T) {
	tests := []struct {
		name     string
		pkgs     []Package
		baseline []string
		want     string // substring of the problems; empty means clean
	}{
		{"downward import is fine", []Package{{Path: "internal/store", Imports: []string{"internal/grammar", "internal/fsutil"}}}, nil, ""},
		{"same layer is fine", []Package{{Path: "internal/store", Imports: []string{"sdk/supervisor"}}}, nil, ""},
		{"upward import fails", []Package{{Path: "internal/grammar", Imports: []string{"internal/store"}}}, nil, "internal/grammar -> internal/store: vocabulary imports higher engine"},
		{"lib imports lib only", []Package{{Path: "internal/fsutil", Imports: []string{"internal/proc"}}}, nil, "lib imports framework package"},
		{"framework imports lib only", []Package{{Path: "internal/proc", Imports: []string{"internal/grammar"}}}, nil, "framework imports vocabulary"},
		{"lib test stays in lib", []Package{{Path: "internal/fsutil", Tests: []string{"internal/store"}}}, nil, "lib imports engine package"},
		{"engine test may reach across", []Package{{Path: "internal/grammar", Tests: []string{"internal/store"}}}, nil, ""},
		{"unplaced package fails", []Package{{Path: "internal/newthing"}}, nil, "internal/newthing: not in a layer"},
		{"subtree placement", []Package{{Path: "cmd/warren-y/sub/deep"}}, nil, ""},
		{"daemon only by cmd", []Package{{Path: "internal/store", Imports: []string{"internal/daemon"}}}, nil, "engine imports higher composition"},
		{"cmd may import composition", []Package{{Path: "cmd/warren", Imports: []string{"internal/daemon"}}}, nil, ""},
		{"plugin imports no internal", []Package{{Path: "cmd/warren-y", Imports: []string{"internal/fsutil"}}}, nil, "plugin imports nothing from internal/"},
		{"plugin test may use testwait", []Package{{Path: "cmd/warren-y", Tests: []string{"internal/testwait"}}}, nil, ""},
		{"plugin test may use warrentest", []Package{{Path: "cmd/warren-y", Tests: []string{"internal/warrentest"}}}, nil, ""},
		{"plugin may not use warrentest outside tests", []Package{{Path: "cmd/warren-y", Imports: []string{"internal/warrentest"}}}, nil, "plugin imports nothing"},
		{"warrentest root may use lib and its set", []Package{{Path: "internal/warrentest", Imports: []string{"internal/fsutil", "internal/testwait"}}}, nil, ""},
		{"warrentest root may not use a framework package", []Package{{Path: "internal/warrentest", Imports: []string{"internal/proc"}}}, nil, "may be imported by plugins' tests"},
		{"warrentest root may not use Warren nouns", []Package{{Path: "internal/warrentest", Imports: []string{"internal/grammar"}}}, nil, "not internal/grammar"},
		{"warrentest root tests may use anything", []Package{{Path: "internal/warrentest", Tests: []string{"internal/store"}}}, nil, ""},
		{"warrentest subpackages are free", []Package{{Path: "internal/warrentest/memnet", Imports: []string{"internal/grammar"}}}, nil, ""},
		{"plugin test may not use other internal", []Package{{Path: "cmd/warren-y", Tests: []string{"internal/fsutil"}}}, nil, "plugin imports nothing"},
		{"sdk may use internal lib and framework", []Package{{Path: "sdk/supervisor", Imports: []string{"internal/fsutil", "internal/proc"}}}, nil, ""},
		{"sdk may not use internal vocabulary", []Package{{Path: "sdk/selector", Imports: []string{"internal/grammar"}}}, nil, "the SDK imports internal vocabulary"},
		{"baseline allows an existing violation", []Package{{Path: "sdk/selector", Imports: []string{"internal/grammar"}}}, []string{"sdk/selector -> internal/grammar"}, ""},
		{"baseline entry that is gone fails", []Package{{Path: "sdk/selector"}}, []string{"sdk/selector -> internal/grammar"}, "in baseline.txt but no longer occurs"},
		{"baseline does not cover a new violation", []Package{{Path: "sdk/selector", Imports: []string{"internal/grammar", "internal/store"}}}, []string{"sdk/selector -> internal/grammar"}, "sdk/selector -> internal/store"},
		{"test-only from non-test fails", []Package{{Path: "internal/store", Imports: []string{"internal/e2e"}}}, nil, "test-only"},
		{"test-only from a test is fine", []Package{{Path: "internal/store", Tests: []string{"internal/e2e"}}}, nil, ""},
		{"test-only may import anything", []Package{{Path: "internal/e2e", Imports: []string{"internal/daemon"}}}, nil, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := problems(t, tt.baseline, tt.pkgs...)
			if tt.want == "" && got != "" || !strings.Contains(got, tt.want) {
				t.Errorf("problems = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestLayersOf(t *testing.T) {
	l := Layers{"cmd/...": Cmd, "cmd/a/fake": TestOnly}
	for pkg, want := range map[string]string{"cmd": Cmd, "cmd/a": Cmd, "cmd/a/fake": TestOnly, "cmd/a/fake/x": Cmd, "cmdx": ""} {
		if got, _ := l.Of(pkg); got != want {
			t.Errorf("Of(%q) = %q, want %q", pkg, got, want)
		}
	}
}

// The repository's own layers file and baseline hold: this is the check CI
// runs, so a violation shows up in go test as well.
func TestRepository(t *testing.T) {
	if testing.Short() {
		t.Skip("runs go list")
	}
	got, err := run("../..")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, nil) {
		t.Errorf("layerlint reports:\n%s", strings.Join(got, "\n"))
	}
}
