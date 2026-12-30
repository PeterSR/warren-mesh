package main

import (
	"fmt"
	"io"
	"os"

	"github.com/warren-mesh/warren-mesh/internal/termsafe"
)

// Everything the CLI prints goes through termOut and termErr (or outf and
// outln), which drop what a terminal would act on. Text from another node or
// from the daemon then cannot reach the terminal uncleaned by accident. The
// testlint rule flags a direct fmt.Print*, os.Stdout or os.Stderr in this
// package. The one exempt path is rawOut, for a single secret value
// and a piped stream.

// cleanWriter cleans each write with termsafe.Clean, and reports the whole
// write as taken so a caller never sees a short count. A write is cleaned as
// one piece, so a multi byte character split over two writes is dropped: a
// stream that is copied in chunks goes through newSanitizedWriter instead.
type cleanWriter struct{ w io.Writer }

func (c cleanWriter) Write(p []byte) (int, error) {
	if _, err := io.WriteString(c.w, termsafe.Clean(string(p))); err != nil {
		return 0, err
	}
	return len(p), nil
}

// termOut is standard output, cleaned.
func termOut() io.Writer { return cleanWriter{os.Stdout} } // termsafe:ok the cleaning writer itself

// termErr is standard error, cleaned.
func termErr() io.Writer { return cleanWriter{os.Stderr} } // termsafe:ok the cleaning writer itself

// rawOut is standard output with nothing dropped, for the bytes of one
// secret value (docs/secrets.md) and of a stream that is not shown on a
// terminal (dialOut).
func rawOut() io.Writer { return os.Stdout } // termsafe:ok a single raw value or a piped stream, byte for byte, by design

func outf(format string, a ...any) { _, _ = fmt.Fprintf(termOut(), format, a...) }
func outln(a ...any)               { _, _ = fmt.Fprintln(termOut(), a...) }

// changeLine words one change's outcome as one terminal safe line. The
// reason can come from another node.
func changeLine(kind, name, outcome, reason string, generation uint64) string {
	line := kind + "/" + name + " " + outcome
	if reason != "" {
		line += " (" + reason + ")"
	}
	if generation != 0 {
		line += fmt.Sprintf(" generation %d", generation)
	}
	return termsafe.Line(line)
}

// stdoutIsTerminal reports whether standard output is a terminal (a
// character device that is not the null device). A variable so a test can
// stand in a terminal.
var stdoutIsTerminal = func() bool {
	fi, err := os.Stdout.Stat() // termsafe:ok only the file's mode
	if err != nil || fi.Mode()&os.ModeCharDevice == 0 {
		return false
	}
	if null, err := os.Stat(os.DevNull); err == nil && os.SameFile(fi, null) {
		return false
	}
	return true
}

// writeRevealed writes one Secret value raw, byte for byte, unless the
// output is a terminal and raw was not asked for: the value can come from
// another member.
func writeRevealed(w io.Writer, v []byte, secret, value string, raw, terminal bool) error {
	if terminal && !raw {
		return fmt.Errorf("secret reveal writes a value raw, and a Secret's value can come from another member: pipe it (warren secret reveal %s %s | ...) or pass --raw to print it to the terminal anyway", secret, value)
	}
	_, err := w.Write(v)
	return err
}
