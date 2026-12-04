// Command changelog prints the CHANGELOG.md section of one version, without
// its heading, for the release notes. It fails when the section is missing or
// empty.
//
//	go run ./scripts/changelog 0.1.0-rc.1 [CHANGELOG.md]
//
// A leading v is ignored, so a tag name works too. Headings and link
// definitions inside fenced code blocks are part of the text. The section
// ends at the next "## [" heading, or at the link definitions that close the
// file.
package main

import (
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) < 1 || len(args) > 2 {
		fmt.Fprintln(stderr, "usage: go run ./scripts/changelog VERSION [CHANGELOG]")
		return 2
	}
	version := strings.TrimPrefix(args[0], "v")
	changelog := "CHANGELOG.md"
	if len(args) == 2 {
		changelog = args[1]
	}
	text, err := os.ReadFile(changelog)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	notes, ok := Section(string(text), version)
	if !ok {
		fmt.Fprintf(stderr, "%s has no section, or an empty one, for version %s\n", changelog, version)
		return 1
	}
	fmt.Fprint(stdout, notes)
	return 0
}

var (
	fenceRe   = regexp.MustCompile("^ *(```|~~~)")
	linkDefRe = regexp.MustCompile(`^ {0,3}\[[^\]]+\]:[ \t]*[^ \t]`)
	blankRe   = regexp.MustCompile(`^[ \t]*$`)
)

// Section returns the text of the "## [version]" section of a changelog,
// without its heading and without the blank lines around it, each line ending
// in a newline. ok is false when the section is missing or only whitespace.
func Section(changelog, version string) (notes string, ok bool) {
	lines := strings.Split(changelog, "\n")
	if lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	heading := "## [" + version + "]"

	// The footer: the link definitions and blank lines after the last other
	// line, outside fences.
	inFence := false
	lastBody := -1
	for i, l := range lines {
		if fenceRe.MatchString(l) {
			inFence = !inFence
			lastBody = i
			continue
		}
		if inFence || (!blankRe.MatchString(l) && !linkDefRe.MatchString(l)) {
			lastBody = i
		}
	}

	var section []string
	inFence = false
	found := false
	for i := 0; i <= lastBody; i++ {
		l := lines[i]
		if fenceRe.MatchString(l) {
			inFence = !inFence
		} else if !inFence && strings.HasPrefix(l, "## [") {
			if found {
				break
			}
			if strings.HasPrefix(l, heading) {
				found = true
				continue
			}
		}
		if found {
			section = append(section, l)
		}
	}

	// Without the blank lines around it.
	first, last := -1, -1
	for i, l := range section {
		if strings.Trim(l, " \t") != "" {
			if first < 0 {
				first = i
			}
			last = i
		}
	}
	if first < 0 {
		return "", false
	}
	var b strings.Builder
	for _, l := range section[first : last+1] {
		b.WriteString(l)
		b.WriteByte('\n')
	}
	return b.String(), true
}
