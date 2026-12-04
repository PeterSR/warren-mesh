package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const sample = `# Changelog

## [Unreleased]

## [0.2.0] - 2026-02-01

### Added

- the new thing

` + "```" + `
## [9.9.9] inside a fence
[fenced]: https://example.invalid/fenced
` + "```" + `

## [0.2.0-rc.1] - 2026-01-15

- a candidate

## [0.1.0] - 2026-01-01

## [0.0.1] - 2025-12-01

- first

[Unreleased]: https://example.invalid/compare/v0.2.0...HEAD
[0.2.0]: https://example.invalid/compare/v0.1.0...v0.2.0
 [0.1.0]: https://example.invalid/releases/v0.1.0
`

func TestSection(t *testing.T) {
	tests := []struct {
		name, text, version string
		want                string
		ok                  bool
	}{
		{"present, with a fenced heading and link", sample, "0.2.0",
			"### Added\n\n- the new thing\n\n```\n## [9.9.9] inside a fence\n[fenced]: https://example.invalid/fenced\n```\n", true},
		{"prerelease section is not the release", sample, "0.2.0-rc.1", "- a candidate\n", true},
		{"prefix of another version is exact on the closing bracket", sample, "0.2", "", false},
		{"empty section", sample, "0.1.0", "", false},
		{"unreleased is empty", sample, "Unreleased", "", false},
		{"missing section", sample, "7.0.0", "", false},
		{"last section ends at the link definitions", sample, "0.0.1", "- first\n", true},
		{"no trailing newline", "## [1.0.0]\n\ntext", "1.0.0", "text\n", true},
		{"crlf-free blank lines with spaces are trimmed", "## [1.0.0]\n  \t\nx\n \n\n## [0.9.0]\n", "1.0.0", "x\n", true},
		{"empty file", "", "1.0.0", "", false},
		{"link lines only", "## [1.0.0]\n[1.0.0]: https://example.invalid\n", "1.0.0", "", false},
		{"link-like line before another heading stays", "## [1.0.0]\n[x]: y\ntext\n## [0.9.0]\n", "1.0.0", "[x]: y\ntext\n", true},
		{"tilde fence hides heading", "## [1.0.0]\n~~~\n## [0.9.0]\n~~~\nend\n", "1.0.0", "~~~\n## [0.9.0]\n~~~\nend\n", true},
		{"link definition inside a fence at the end is text", "## [1.0.0]\ntext\n```\n[a]: b\n```\n", "1.0.0", "text\n```\n[a]: b\n```\n", true},
		{"indented four spaces is not a link definition", "## [1.0.0]\ntext\n    [a]: b\n", "1.0.0", "text\n    [a]: b\n", true},
		{"heading with a date suffix", "## [1.0.0] - 2026-01-01\nbody\n", "1.0.0", "body\n", true},
		{"same heading twice stops at the second", "## [1.0.0]\none\n## [1.0.0]\ntwo\n", "1.0.0", "one\n", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := Section(tt.text, tt.version)
			if ok != tt.ok || got != tt.want {
				t.Fatalf("Section(%q) = %q, %v; want %q, %v", tt.version, got, ok, tt.want, tt.ok)
			}
		})
	}
}

func TestRun(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "CHANGELOG.md")
	if err := os.WriteFile(file, []byte(sample), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir)

	do := func(args ...string) (code int, out, errOut string) {
		var o, e bytes.Buffer
		code = run(args, &o, &e)
		return code, o.String(), e.String()
	}

	t.Run("tag name with v, default file", func(t *testing.T) {
		code, out, errOut := do("v0.0.1")
		if code != 0 || out != "- first\n" || errOut != "" {
			t.Fatalf("got %d %q %q", code, out, errOut)
		}
	})
	t.Run("prerelease tag", func(t *testing.T) {
		code, out, _ := do("v0.2.0-rc.1", file)
		if code != 0 || out != "- a candidate\n" {
			t.Fatalf("got %d %q", code, out)
		}
	})
	t.Run("missing section", func(t *testing.T) {
		code, out, errOut := do("v3.0.0")
		if code != 1 || out != "" || !strings.Contains(errOut, "no section, or an empty one, for version 3.0.0") {
			t.Fatalf("got %d %q %q", code, out, errOut)
		}
	})
	t.Run("empty section", func(t *testing.T) {
		if code, out, _ := do("0.1.0"); code != 1 || out != "" {
			t.Fatalf("got %d %q", code, out)
		}
	})
	t.Run("only one v is stripped", func(t *testing.T) {
		if code, _, _ := do("vv0.0.1"); code != 1 {
			t.Fatalf("got %d", code)
		}
	})
	t.Run("usage", func(t *testing.T) {
		for _, args := range [][]string{{}, {"1", "2", "3"}} {
			if code, _, errOut := do(args...); code != 2 || !strings.Contains(errOut, "usage") {
				t.Fatalf("%v: got %d %q", args, code, errOut)
			}
		}
	})
	t.Run("unreadable file", func(t *testing.T) {
		if code, _, _ := do("1.0.0", filepath.Join(dir, "none.md")); code != 2 {
			t.Fatalf("got %d", code)
		}
	})
}
