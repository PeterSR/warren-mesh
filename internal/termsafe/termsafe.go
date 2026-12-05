// Package termsafe cleans text that came from another host before it is
// shown on a terminal.
package termsafe

import (
	"fmt"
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

// Line cleans text that must stay on one line, an error or a refusal's
// detail: every line separator (newline, carriage return, vertical tab,
// form feed, NEL, U+2028, U+2029) and tab becomes a space, so remote text
// cannot start a line that looks like the program's own, and what is not
// printable is dropped. Use Clean for text that is meant to span lines.
func Line(s string) string {
	return strings.Map(func(r rune) rune {
		switch r {
		case '\n', '\r', '\v', '\f', '\t', '\u0085', '\u2028', '\u2029':
			return ' '
		}
		if Printable(r) {
			return r
		}
		return -1
	}, s)
}

// EscapeJSON makes indented JSON safe for a terminal without changing what it
// says: a character that is not printable (C1, bidi, format characters, a
// noncharacter) becomes its \u escape, so the output still parses to the same
// value. JSON text escapes the C0 controls itself, and the newlines and
// spaces of the indentation are kept.
func EscapeJSON(s string) string {
	var b strings.Builder
	for _, r := range s {
		switch {
		case r == '\n' || Printable(r):
			b.WriteRune(r)
		case r == utf8.RuneError:
			b.WriteString(`\ufffd`)
		case r >= 0x10000:
			r -= 0x10000
			fmt.Fprintf(&b, `\u%04x\u%04x`, 0xd800+(r>>10), 0xdc00+(r&0x3ff))
		default:
			fmt.Fprintf(&b, `\u%04x`, r)
		}
	}
	return b.String()
}
