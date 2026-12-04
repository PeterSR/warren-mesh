// Package termsafe cleans text that came from another host before it is
// shown on a terminal.
package termsafe

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// Printable reports whether r may be shown: a printable character that is
// not an invalid byte. Controls (C0 and C1) and format characters such as
// bidi overrides are not printable.
func Printable(r rune) bool { return unicode.IsPrint(r) && r != utf8.RuneError }

// Clean drops everything but printable text, newlines and tabs.
func Clean(s string) string {
	return strings.Map(func(r rune) rune {
		if r == '\n' || r == '\t' || Printable(r) {
			return r
		}
		return -1
	}, s)
}
