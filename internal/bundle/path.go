// Package bundle reads, checks and extracts Warren bundles:
// format 1 is a flat tar.gz with `warren.yaml` at its root, whose first
// document is the Bundle header and whose further documents, together with
// those of the optional `warren.*.yaml` files, are the objects the bundle
// carries. A preset is a bundle that is only a `warren.yaml`, always signed
// with minisign.
//
// Everything here treats its input as hostile: one containment rule covers
// tar entry names and the paths manifests name, only regular files are
// extracted, and sizes, counts and depth are bounded before anything is
// written. Extraction goes to a private staging directory that is published
// with one rename only once every check passed.
package bundle

import (
	"errors"
	"fmt"
	"strings"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
)

// Limits.
const (
	// MaxCompressed bounds the bundle file.
	MaxCompressed = 1 << 30
	// MaxExpanded bounds the bytes the tar stream expands to, headers and
	// padding included, so a small file cannot unpack into a large one.
	MaxExpanded = 1 << 30
	// MaxFiles bounds the entries of a bundle.
	MaxFiles = 10000
	// MaxDepth bounds the components of an entry name.
	MaxDepth = 16
	// MaxManifest bounds the manifest files of a bundle, together.
	MaxManifest = 1 << 20
	// maxPath bounds an entry name (fsutil.MaxPortableName one component).
	maxPath = 1024
)

// ErrInvalid marks a bundle, manifest or path that breaks a rule. Callers
// report it as a refusal; it is never retried with the same bytes.
var ErrInvalid = errors.New("bundle: invalid")

// ErrMismatch marks a bundle file whose bytes do not hash to the sha256 it
// is stored under (it also wraps ErrInvalid). The bytes are wrong, not the
// bundle the sha256 names: the caller drops the file and fetches it again.
var ErrMismatch = errors.New("bundle: hash mismatch")

func mismatchf(format string, args ...any) error {
	return fmt.Errorf("%w: %w: %s", ErrInvalid, ErrMismatch, fmt.Sprintf(format, args...))
}

func invalidf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, args...))
}

// CheckPath is the one containment rule for every path in a bundle: tar entry
// names and the relative paths a manifest names. A path is relative, uses
// "/" only, has no empty, "." or ".." component, at most MaxDepth components
// of portable characters (letters, digits, '.', '_', '-', '+'), no component
// that Windows treats specially (a reserved device name, or a name ending in
// a dot), and stays below the length limits. Restricting the characters
// rules out Unicode normalisation aliases; case aliases are a property of a
// set of paths and are checked where the set is known.
func CheckPath(p string) error {
	if p == "" || len(p) > maxPath {
		return invalidf("path %q is empty or longer than %d bytes", p, maxPath)
	}
	if strings.HasPrefix(p, "/") {
		return invalidf("path %q is absolute", p)
	}
	parts := strings.Split(p, "/")
	if len(parts) > MaxDepth {
		return invalidf("path %q is deeper than %d", p, MaxDepth)
	}
	for _, c := range parts {
		if err := checkComponent(c); err != nil {
			return invalidf("path %q: %v", p, err)
		}
	}
	return nil
}

func checkComponent(c string) error { return fsutil.PortableName(c) }

// entryName turns a tar header name into a bundle path: one leading "./" is
// dropped (tar -C dir . writes it), and a directory entry's trailing "/".
// The root entry "./" yields "".
func entryName(name string, dir bool) (string, error) {
	n := strings.TrimPrefix(name, "./")
	if dir {
		n = strings.TrimSuffix(n, "/")
		if n == "" || n == "." {
			return "", nil
		}
	}
	return n, CheckPath(n)
}
