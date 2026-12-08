package main

import (
	"slices"
	"strings"
	"testing"
)

// testShape is a synthetic shape over invented paths that no package move
// of the repository touches: core/ for the internal packages, api for the
// SDK, bin/ for the programs, bin/main for the CLI.
var testShape = Shape{
	IsSDK: func(p string) bool { return p == "api" || strings.HasPrefix(p, "api/") },
	IsPlugin: func(p string) bool {
		return strings.HasPrefix(p, "bin/") && p != "bin/main" && !strings.HasPrefix(p, "bin/main/")
	},
}

var testLayers = Layers{
	"core/tw":               Lib,
	"core/lib1":             Lib,
	"core/fw1":              Framework,
	"core/voc1":             Vocabulary,
	"core/eng1":             Engine,
	"core/comp1":            Composition,
	"core/e2e/...":          TestOnly,
	"core/wt":               TestOnly,
	"core/wt/sub":           TestOnly,
	"api/eng1":              Engine,
	"api/voc1":              Vocabulary,
	"bin/...":               Cmd,
	"bin/p-x/internal/fake": TestOnly,
}

func problems(t *testing.T, baseline []string, pkgs ...Package) string {
	t.Helper()
	b := map[string]bool{}
	for _, k := range baseline {
		b[k] = true
	}
	return strings.Join(Check(testShape, testLayers, b, pkgs), "\n")
}

func TestCheck(t *testing.T) {
	tests := []struct {
		name     string
		pkgs     []Package
		baseline []string
		want     string // substring of the problems; empty means clean
	}{
		{"downward import is fine", []Package{{Path: "core/eng1", Imports: []string{"core/voc1", "core/lib1"}}}, nil, ""},
		{"same layer is fine", []Package{{Path: "core/eng1", Imports: []string{"api/eng1"}}}, nil, ""},
		{"upward import fails", []Package{{Path: "core/voc1", Imports: []string{"core/eng1"}}}, nil, "core/voc1 -> core/eng1: vocabulary imports higher engine"},
		{"lib imports lib only", []Package{{Path: "core/lib1", Imports: []string{"core/fw1"}}}, nil, "lib imports framework package"},
		{"framework imports lib only", []Package{{Path: "core/fw1", Imports: []string{"core/voc1"}}}, nil, "framework imports vocabulary"},
		{"lib test stays in lib", []Package{{Path: "core/lib1", Tests: []string{"core/eng1"}}}, nil, "lib imports engine package"},
		{"engine test may reach across", []Package{{Path: "core/voc1", Tests: []string{"core/eng1"}}}, nil, ""},
		{"unplaced package fails", []Package{{Path: "core/newthing"}}, nil, "core/newthing: not in a layer"},
		{"subtree placement", []Package{{Path: "bin/p-y/sub/deep"}}, nil, ""},
		{"daemon only by cmd", []Package{{Path: "core/eng1", Imports: []string{"core/comp1"}}}, nil, "engine imports higher composition"},
		{"cmd may import composition", []Package{{Path: "bin/main", Imports: []string{"core/comp1"}}}, nil, ""},
		{"plugin imports no internal", []Package{{Path: "bin/p-y", Imports: []string{"core/lib1"}}}, nil, "a plugin imports from the repository only the SDK"},
		{"plugin may not use warrentest outside tests", []Package{{Path: "bin/p-y", Imports: []string{"core/wt"}}}, nil, "a plugin imports from the repository only the SDK"},
		{"plugin test may not use other internal", []Package{{Path: "bin/p-y", Tests: []string{"core/lib1"}}}, nil, "a plugin imports from the repository only the SDK"},
		{"SDK may not use core lib", []Package{{Path: "api/eng1", Imports: []string{"core/lib1"}}}, nil, "the SDK imports nothing of the repository outside the SDK"},
		{"SDK may not use core vocabulary", []Package{{Path: "api/voc1", Imports: []string{"core/voc1"}}}, nil, "the SDK imports nothing of the repository outside the SDK"},
		{"baseline allows an existing violation", []Package{{Path: "core/voc1", Imports: []string{"core/eng1"}}}, []string{"core/voc1 -> core/eng1"}, ""},
		{"baseline entry that is gone fails", []Package{{Path: "core/voc1"}}, []string{"core/voc1 -> core/eng1"}, "in baseline.txt but no longer occurs"},
		{"baseline does not cover a new violation", []Package{{Path: "core/voc1", Imports: []string{"core/eng1", "core/comp1"}}}, []string{"core/voc1 -> core/eng1"}, "core/voc1 -> core/comp1"},
		{"plugin may use the SDK", []Package{{Path: "bin/p-y", Imports: []string{"api/voc1"}, Tests: []string{"api/eng1"}}}, nil, ""},
		{"plugin may use its own packages", []Package{{Path: "bin/p-y", Imports: []string{"bin/p-y/internal/fake"}}}, nil, ""},
		{"plugin may not use another plugin", []Package{{Path: "bin/p-y", Imports: []string{"bin/p-x/internal/fake"}}}, nil, "a plugin imports from the repository only the SDK"},
		{"SDK baseline line is refused", []Package{{Path: "api/voc1", Imports: []string{"core/voc1"}}}, []string{"api/voc1 -> core/voc1"}, "the SDK imports nothing of the repository outside the SDK"},
		{"SDK baseline line is refused with its reason", []Package{{Path: "api/voc1", Imports: []string{"core/voc1"}}}, []string{"api/voc1 -> core/voc1"}, "the SDK rule takes no baseline; delete the line"},
		{"test-only from non-test fails", []Package{{Path: "core/eng1", Imports: []string{"core/e2e"}}}, nil, "test-only"},
		{"test-only from a test is fine", []Package{{Path: "core/eng1", Tests: []string{"core/e2e"}}}, nil, ""},
		{"test-only may import anything", []Package{{Path: "core/e2e", Imports: []string{"core/comp1"}}}, nil, ""},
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
