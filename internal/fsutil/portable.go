package fsutil

import (
	"errors"
	"fmt"
	"strings"
)

// MaxPortableName bounds one portable name.
const MaxPortableName = 255

// PortableName checks one path component that must name the same file on
// every supported system: not empty, "." or "..", at most MaxPortableName
// bytes of letters, digits, '.', '_', '-' and '+', not ending in a dot, and
// not a device name Windows resolves in every directory (CON, NUL, COM1,
// ..., with or without an extension). Restricting the characters rules out
// Unicode normalisation aliases. Bundle paths and the files of the link
// bootstrap protocol share it.
func PortableName(c string) error {
	switch {
	case c == "":
		return errors.New("empty component")
	case c == "." || c == "..":
		return fmt.Errorf("component %q", c)
	case len(c) > MaxPortableName:
		return errors.New("component too long")
	case strings.HasSuffix(c, "."):
		return fmt.Errorf("component %q ends in a dot", c)
	}
	for i := 0; i < len(c); i++ {
		b := c[i]
		if !(b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9' || b == '.' || b == '_' || b == '-' || b == '+') {
			return fmt.Errorf("component %q has the character %q", c, b)
		}
	}
	if windowsReserved(c) {
		return fmt.Errorf("component %q is a reserved device name", c)
	}
	return nil
}

// windowsReserved reports the device names Windows resolves in every
// directory, with or without an extension.
func windowsReserved(c string) bool {
	base, _, _ := strings.Cut(strings.ToUpper(c), ".")
	switch base {
	case "CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$":
		return true
	}
	if len(base) == 4 && (strings.HasPrefix(base, "COM") || strings.HasPrefix(base, "LPT")) {
		d := base[3]
		return d >= '0' && d <= '9'
	}
	return false
}
