package fsutil

import (
	"errors"
	"fmt"
	"io"
	"os"
)

// ErrScript is wrapped by the error CheckNotScript returns for a script.
var ErrScript = errors.New("is a script")

// IsScript reports whether b, the start of a file, begins with #!.
func IsScript(b []byte) bool { return len(b) >= 2 && b[0] == '#' && b[1] == '!' }

// ScriptError is the refusal of a script named name: Warren checks a running
// program by the hash of its executable image, which for a script is the
// interpreter, so a script can never be verified.
func ScriptError(name string) error {
	return fmt.Errorf("%s %w (#!); Warren runs only executables it can check by hash. "+
		"Use the interpreter as the path and the script as an argument, "+
		"for example path: /usr/bin/python3, args: [app.py]", name, ErrScript)
}

// CheckNotScript refuses the file at path when it starts with #!. A file that
// does not exist, is not a regular file or cannot be read is not refused here:
// the caller's own checks report that. Only a regular file is opened, so a
// FIFO or device at path cannot block the caller.
func CheckNotScript(path string) error {
	if fi, err := os.Stat(path); err != nil || !fi.Mode().IsRegular() {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	var head [2]byte
	n, err := io.ReadFull(f, head[:])
	if err != nil && n < 2 {
		return nil
	}
	if IsScript(head[:n]) {
		return ScriptError(path)
	}
	return nil
}
