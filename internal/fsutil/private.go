package fsutil

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// CheckPrivateDir refuses a directory that is not private to this user: a
// symlink or anything but a directory, one owned by another user, or one
// that is accessible to group or others. The path is not followed (Lstat),
// so a directory someone else swapped for a link is refused. Use it on
// directories that hold sockets and keys, after creating them with mode
// 0700.
//
// On Windows the owner and the mode bits cannot be read from the file info
// (OwnerUID reports nothing, and Go fakes the permission bits), so only the
// symlink and directory checks apply there: the directories Warren uses live
// under the user's own %LOCALAPPDATA%, whose access control list already
// limits them to that user.
func CheckPrivateDir(path string) error {
	fi, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%s is a symbolic link, not a directory", path)
	}
	if !fi.IsDir() {
		return fmt.Errorf("%s is not a directory", path)
	}
	if uid, ok := OwnerUID(fi); ok && uid != os.Geteuid() {
		return fmt.Errorf("%s is owned by uid %d, not by this user (uid %d)", path, uid, os.Geteuid())
	}
	if _, ok := OwnerUID(fi); ok && fi.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("%s has mode %04o: it must not be accessible to group or others (chmod 700 it)", path, fi.Mode().Perm())
	}
	return nil
}

// WindowsNameVariant reports whether a path component could name another file
// than its text says on Windows: a trailing dot or space (dropped by the file
// system), an 8.3 short name (contains ~) or an alternate data stream (contains
// :). It is a pure function so that it can be tested everywhere.
func WindowsNameVariant(name string) bool {
	if name == "" {
		return false
	}
	last := name[len(name)-1]
	return last == '.' || last == ' ' || strings.ContainsAny(name, "~:")
}

// MkdirPrivate makes each of dirs in turn (os.MkdirAll, mode 0700) and
// checks it with CheckPrivateDir before the next is made, so nothing is made
// inside a directory that is not private to this user. List a parent before
// its child.
func MkdirPrivate(dirs ...string) error {
	for _, dir := range dirs {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return err
		}
		if err := CheckPrivateDir(dir); err != nil {
			return err
		}
	}
	return nil
}

// MkdirPrivateRuntime makes a mesh's runtime directory, <base>/<mesh>, and
// checks that both it and its base are private to this user (see
// CheckPrivateDir); the base is checked before anything is made in it. The
// base can be a /tmp fallback that another user made first, who could then
// swap the mesh's directory for one of their own, so it is never trusted
// for being there.
func MkdirPrivateRuntime(dir string) error {
	if err := MkdirPrivate(filepath.Dir(dir), dir); err != nil {
		return runtimeError(err)
	}
	return nil
}

// CheckPrivateRuntime is MkdirPrivateRuntime for a caller that only uses the
// runtime directory: nothing is made, and a base or directory that is not
// there yet passes (whatever then dials into it reports that).
func CheckPrivateRuntime(dir string) error {
	for _, d := range []string{filepath.Dir(dir), dir} {
		err := CheckPrivateDir(d)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return runtimeError(err)
		}
	}
	return nil
}

func runtimeError(err error) error {
	return fmt.Errorf("runtime directory: %w (use a directory of your own: set XDG_RUNTIME_DIR, WARREN_RUNTIME_DIR or --runtime-dir)", err)
}

// TightenDir makes the directory at dir private to this user: mode 0700,
// whatever an earlier version created it with.
func TightenDir(dir string) error {
	fi, err := os.Stat(dir)
	if err != nil {
		return err
	}
	if fi.Mode().Perm() == 0o700 {
		return nil
	}
	return os.Chmod(dir, 0o700)
}

// TightenNamed makes each of the named regular files directly in dir private
// to this user (mode 0600) when it gives anything to group or others. A name
// that does not exist, or has no regular file behind it, is skipped. Unlike
// TightenFiles it leaves every other file of dir alone: for a directory that
// holds files of others.
func TightenNamed(dir string, names ...string) error {
	for _, name := range names {
		path := filepath.Join(dir, name)
		fi, err := os.Lstat(path)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if !fi.Mode().IsRegular() || fi.Mode().Perm()&0o077 == 0 {
			continue
		}
		if err := os.Chmod(path, 0o600); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	return nil
}

// TightenFiles makes each regular file directly in dir private to this user
// (mode 0600) when it gives anything to group or others, and leaves the
// rest alone. A file that disappears meanwhile is skipped (a SQLite -wal or
// -shm can). It repairs state files an earlier version created with the
// process's umask.
func TightenFiles(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !e.Type().IsRegular() {
			continue
		}
		fi, err := e.Info()
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if fi.Mode().Perm()&0o077 == 0 {
			continue
		}
		if err := os.Chmod(filepath.Join(dir, e.Name()), 0o600); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	return nil
}
