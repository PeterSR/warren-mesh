package daemon

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/svc"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/grammar"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/platform"
)

// The runtime layout of one mesh, under <runtime>/<mesh>/:
//
//	control.sock  supervisor.sock  lifecycle.sock  admin/to/<svc>@<node>.sock
//	programs/<program>/ service.sock to/ link.sock dial.sock admission.sock store.sock
//	programs/<program>/i<n>/ in.sock secrets/
//	children/<child>/ to/ serve/<service>.sock
//
// Unix socket paths are short (platform.MaxSunPath), so the longest paths
// the layout can produce are checked when Warren starts, and each program's
// own paths again when it is created.

// maxInstance is the longest instance directory name counted in the check.
const maxInstance = "i999999"

func longName() string { return strings.Repeat("x", object.MaxNodeScopedName) }

// longestPaths are the longest fixed socket paths under a runtime directory:
// a program with a name of the full length, its highest instance, and a
// child with a service of the full length.
func longestPaths(runtimeDir string) []string {
	p := svc.ProgramDir(runtimeDir, longName())
	return []string{
		filepath.Join(runtimeDir, "lifecycle.sock"),
		filepath.Join(p, "admission.sock"),
		filepath.Join(p, maxInstance, "in.sock"),
		filepath.Join(runtimeDir, "children", longName(), "serve", longName()+".sock"),
	}
}

// checkLayout refuses a runtime directory too deep for the layout.
func checkLayout(runtimeDir string) error {
	if !filepath.IsAbs(runtimeDir) {
		return errors.New("the runtime directory must be an absolute path")
	}
	for _, p := range longestPaths(runtimeDir) {
		if len(p) > platform.MaxSunPath {
			return fmt.Errorf("runtime directory %s is too long: the socket path %s would be %d bytes, over the %d byte limit",
				runtimeDir, p, len(p), platform.MaxSunPath)
		}
	}
	return nil
}

// CheckRuntime checks the runtime directory of one mesh, <base>/<mesh>, and
// when it is too deep says how long a mesh name can be on this host.
func CheckRuntime(base, mesh string) error {
	dir := filepath.Join(base, mesh)
	err := checkLayout(dir)
	if err == nil {
		return nil
	}
	for n := grammar.MaxMeshName; n >= 1; n-- {
		if checkLayout(filepath.Join(base, strings.Repeat("x", n))) == nil {
			return fmt.Errorf("mesh name %q is too long for this host: sockets under %s would pass the %d byte path limit; the longest mesh name that fits under %s is %d bytes (or use a shorter runtime directory)",
				mesh, dir, platform.MaxSunPath, base, n)
		}
	}
	return fmt.Errorf("the runtime directory %s is too long for any mesh name: %w", base, err)
}

// checkProgramPaths checks the socket paths of one program.
func checkProgramPaths(runtimeDir, program string) error {
	dir := svc.ProgramDir(runtimeDir, program)
	for _, f := range []string{"admission.sock", filepath.Join(maxInstance, "in.sock")} {
		if p := filepath.Join(dir, f); len(p) > platform.MaxSunPath {
			return fmt.Errorf("socket path %s is %d bytes, over the %d byte limit", p, len(p), platform.MaxSunPath)
		}
	}
	return nil
}

// reservedEntry reports whether name, the first component under a program's
// directory, is something Warren serves or manages there: its role sockets,
// the to/ directory, the secrets and the instance directories. On Windows
// the name is first normalized the way the file system does (trailing dots
// and spaces are dropped).
func reservedEntry(name string) bool {
	return reservedEntryOn(name, fsutil.HasDriveVolumes)
}

func reservedEntryOn(name string, windows bool) bool {
	if windows {
		name = strings.TrimRight(name, ". ")
	}
	for _, r := range []string{"admission.sock", "link.sock", "service.sock", "dial.sock", "store.sock", "to", "secrets"} {
		if strings.EqualFold(name, r) {
			return true
		}
	}
	if len(name) > 1 && (name[0] == 'i' || name[0] == 'I') {
		return strings.Trim(name[1:], "0123456789") == ""
	}
	return false
}

// checkListen checks the socket a raw Service's program listens on; see
// resolveListen.
func checkListen(runtimeDir, program, listen string, local bool) error {
	_, err := resolveListen(runtimeDir, program, listen, local)
	return err
}

// resolveListen checks the socket a raw Service's program listens on and
// returns the path with every symlink followed, which is what is dialed. The
// path is absolute, clean (no `..` and no repeated or trailing separators:
// `..` after a symlink would leave the directory the text says), short
// enough, and on Windows has no component that the file system could read as
// another name. Resolved, it does not lie inside this mesh's runtime
// directory except under the program's own directory, and there not onto
// anything Warren serves or manages. A path outside the program's directory
// (and outside the runtime directory) is accepted only when local is true:
// the Service was applied by this node itself and not committed from a
// remote request (raw Service listen). Symlinks in the
// part of the path that exists are followed; the check is run again when a
// stream is delivered, since the path may exist then and be different.
func resolveListen(runtimeDir, program, listen string, local bool) (string, error) {
	if listen == "" {
		return "", nil
	}
	if !filepath.IsAbs(listen) {
		return "", errors.New("listen must be an absolute path")
	}
	if listen != filepath.Clean(listen) {
		return "", errors.New("listen must be a clean path (no .., no repeated or trailing separators)")
	}
	for _, c := range strings.Split(listen[len(filepath.VolumeName(listen)):], string(filepath.Separator)) {
		if c == ".." {
			return "", errors.New("listen must not contain the .. path element")
		}
		if fsutil.HasDriveVolumes && fsutil.WindowsNameVariant(c) {
			return "", fmt.Errorf("listen component %q could name another file on Windows (trailing dot or space, ~ or :)", c)
		}
	}
	if len(listen) > platform.MaxSunPath {
		return "", fmt.Errorf("listen is %d bytes, over the %d byte limit of a socket path", len(listen), platform.MaxSunPath)
	}
	root := resolve(runtimeDir)
	p := resolve(listen)
	if inside(root, p) {
		own := filepath.Join(root, "programs", program)
		if !inside(own, p) || p == own {
			return "", fmt.Errorf("listen %s is inside Warren's runtime directory but not under programs/%s/", listen, program)
		}
		rel, _ := filepath.Rel(own, p)
		if first := strings.Split(rel, string(filepath.Separator))[0]; reservedEntry(first) {
			return "", fmt.Errorf("listen %s is %s, which Warren serves or manages in the program directory", listen, first)
		}
		return p, nil
	}
	if !local {
		return "", fmt.Errorf("listen %s is outside programs/%s/: only the operator of this node may point a raw Service there", listen, program)
	}
	return p, nil
}

// resolve follows the symlinks of the longest existing prefix of p.
func resolve(p string) string {
	p = filepath.Clean(p)
	rest := ""
	for {
		if r, err := filepath.EvalSymlinks(p); err == nil {
			return filepath.Join(r, rest)
		}
		parent := filepath.Dir(p)
		if parent == p {
			return filepath.Join(p, rest)
		}
		rest = filepath.Join(filepath.Base(p), rest)
		p = parent
	}
}

func inside(dir, p string) bool {
	rel, err := filepath.Rel(dir, p)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}
